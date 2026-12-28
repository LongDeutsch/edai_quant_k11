# ==============================================================================
# Module: 10_iac.mk - GCP Infrastructure as Code (Terraform + Ansible, Batch A)
# ==============================================================================

IAC_TF_ROOT := infra/terraform
IAC_TF_DIR := infra/terraform/environments/prod
IAC_ANSIBLE_DIR := infra/ansible
IAC_IMAGE_TAG ?= $(shell git rev-parse --short HEAD 2>/dev/null)
IAC_VERIFY_TICKER ?= AAPL
IAC_GOLD_PARQUET ?=
IAC_VAULT_FILE := $(IAC_ANSIBLE_DIR)/group_vars/vault.yml
IAC_VAULT_PASS_DEFAULT := $(HOME)/iac-secrets/ansible-vault-pass

.PHONY: tf-validate ansible-lint iac-check iac-refresh-admin-cidr iac-init iac-plan iac-apply \
        iac-push-image iac-push-dashboard iac-push-mcp iac-push-retrieval iac-push-kserve \
        iac-seed-gcs iac-inventory iac-deploy iac-verify \
        iac-deploy-chatbot-gke iac-verify-chatbot iac-deploy-vault \
        iac-deploy-rag-backend iac-deploy-stack-c iac-verify-stack-c \
        iac-deploy-observability iac-verify-observability iac-run-ab-test \
        iac-teardown-ingress iac-destroy iac-cleanup-check

iac-refresh-admin-cidr: ## Detect local public IPv4 and refresh admin_cidr=/32 before deploy
	@bash infra/iac/refresh-admin-cidr.sh

# --- [ Offline Validation & Rubric Gates (M2-42 / M2-43) ] ---

tf-validate: ## [Rubric M2-42] Format-check, init (-backend=false) & validate all Terraform modules
	@echo "==> [M2-42] Checking Terraform HCL formatting across $(IAC_TF_ROOT)..."
	terraform -chdir=$(IAC_TF_ROOT) fmt -check -recursive
	@echo "==> [M2-42] Initializing provider offline & validating $(IAC_TF_DIR)..."
	terraform -chdir=$(IAC_TF_DIR) init -backend=false -input=false >/dev/null
	terraform -chdir=$(IAC_TF_DIR) validate
	@echo "==> [M2-42] Terraform validation PASSED."

ansible-lint: ## [Rubric M2-43] Syntax-check Ansible playbooks & roles (+ ansible-lint if installed)
	@echo "==> [M2-43] Checking Ansible playbook syntax (site.yml & healthcheck.yml)..."
	@cd $(IAC_ANSIBLE_DIR) && ansible-playbook -i localhost, --syntax-check playbooks/site.yml
	@cd $(IAC_ANSIBLE_DIR) && ansible-playbook -i localhost, --syntax-check playbooks/healthcheck.yml
	@if command -v ansible-lint >/dev/null 2>&1; then \
		echo "==> Running ansible-lint..."; \
		cd $(IAC_ANSIBLE_DIR) && ansible-lint playbooks/site.yml playbooks/healthcheck.yml; \
	else \
		echo "Notice: ansible-lint CLI not installed (optional); ansible-playbook --syntax-check PASSED."; \
	fi
	@echo "==> [M2-43] Ansible validation PASSED."

iac-check: tf-validate ansible-lint ## Run full offline IaC quality & secret-leak gate ($0 cost)
	@echo "==> Running Gitleaks staged secret-leak guard..."
	@if ! docker info >/dev/null 2>&1; then \
		echo "[ERROR] Docker daemon is not running — cannot run Gitleaks container (scripts/security/scan_secrets.sh --staged)."; \
		exit 1; \
	fi
	bash scripts/security/scan_secrets.sh --staged
	BATCH_A_SKIP_PHASES=1 bash infra/iac/verify-batch-a.sh
	bash infra/iac/verify-batch-b.sh
	@echo "==> Full IaC offline check PASSED (Terraform + Ansible + Gitleaks + Batch A/B)."

# --- [ Terraform Provisioning Lifecycle ] ---

iac-init: ## Initialize Terraform prod environment with GCS Remote State backend
	@echo "==> Initializing Terraform in $(IAC_TF_DIR)..."
	terraform -chdir=$(IAC_TF_DIR) init

iac-plan: iac-refresh-admin-cidr ## Preview GCP infrastructure changes and save execution plan (tfplan)
	@echo "==> Planning Terraform changes in $(IAC_TF_DIR)..."
	@eval "$$(bash infra/iac/refresh-admin-cidr.sh --export)"; \
	terraform -chdir=$(IAC_TF_DIR) plan -var="admin_cidr=$${ADMIN_CIDR}" -out=tfplan; \
	printf '%s\n' "$${ADMIN_CIDR}" > "$(IAC_TF_DIR)/tfplan.admin_cidr"

iac-apply: iac-refresh-admin-cidr ## Apply Terraform changes to GCP and print stack outputs
	@echo "==> Applying Terraform configuration in $(IAC_TF_DIR)..."
	@eval "$$(bash infra/iac/refresh-admin-cidr.sh --export)"; \
	PLAN_CIDR="$$(cat "$(IAC_TF_DIR)/tfplan.admin_cidr" 2>/dev/null || true)"; \
	if [ -f "$(IAC_TF_DIR)/tfplan" ] && [ "$${PLAN_CIDR}" = "$${ADMIN_CIDR}" ]; then \
		terraform -chdir=$(IAC_TF_DIR) apply tfplan && rm -f "$(IAC_TF_DIR)/tfplan" "$(IAC_TF_DIR)/tfplan.admin_cidr"; \
	else \
		if [ -f "$(IAC_TF_DIR)/tfplan" ]; then \
			echo "    tfplan cũ không khớp admin_cidr hiện tại ($${ADMIN_CIDR}). Bỏ tfplan và apply lại."; \
			rm -f "$(IAC_TF_DIR)/tfplan" "$(IAC_TF_DIR)/tfplan.admin_cidr"; \
		fi; \
		terraform -chdir=$(IAC_TF_DIR) apply -var="admin_cidr=$${ADMIN_CIDR}"; \
	fi
	@echo "==> Current Terraform outputs:"
	terraform -chdir=$(IAC_TF_DIR) output

# --- [ Artifact Registry (Immutable Git SHA Tag) & GCS Lakehouse Seed ] ---

iac-push-image: ## Build & push clean linux/amd64 serving image with immutable git SHA tag
	@if [ -z "$(IAC_IMAGE_TAG)" ]; then echo "[ERROR] IAC_IMAGE_TAG is empty (git SHA required)."; exit 1; fi
	@echo "==> Building & pushing linux/amd64 serving image (tag=$(IAC_IMAGE_TAG)) to Artifact Registry..."
	@AR_REPO=$$(terraform -chdir=$(IAC_TF_DIR) output -raw artifact_repo_url); \
	REGION=$$(echo "$$AR_REPO" | sed 's/-docker\.pkg\.dev.*//'); \
	echo "    Target image: $$AR_REPO/feature-api:$(IAC_IMAGE_TAG)"; \
	gcloud auth configure-docker "$$REGION-docker.pkg.dev" --quiet; \
	docker buildx build --platform linux/amd64 \
		-f infra/docker/Dockerfile.serving \
		-t "$$AR_REPO/feature-api:$(IAC_IMAGE_TAG)" \
		--push .

iac-seed-gcs: ## Validate & upload Gold Parquet features (+ RAG chunks) to GCS Lakehouse (supports AUTO_BUILD_DATA=1)
	IAC_GOLD_PARQUET="$(IAC_GOLD_PARQUET)" AUTO_BUILD_DATA="$${AUTO_BUILD_DATA:-0}" bash infra/iac/seed-gcs-gold.sh

# --- [ Ansible Dynamic Inventory, Deployment & Auth-Enforced Live Verification ] ---

iac-inventory: ## Render GCP Dynamic Inventory (inventory.gcp.yml) & display discovered hosts
	@echo "==> Rendering GCP Dynamic Inventory & inspecting host graph..."
	bash $(IAC_ANSIBLE_DIR)/scripts/render-gcp-inventory.sh
	cd $(IAC_ANSIBLE_DIR) && ansible-inventory --graph

iac-deploy: ## Refresh local IPv4 admin_cidr, then run Ansible site.yml with immutable tag
	@echo "==> Checking local public IPv4 and syncing admin_cidr before deploy..."
	bash infra/iac/refresh-admin-cidr.sh --sync-cloud
	@echo "==> Checking SSH reachability and reopening host UFW via startup script if blocked..."
	@if [ -f infra/iac/00-env.sh ]; then set -a; . ./infra/iac/00-env.sh; set +a; fi; \
	bash infra/iac/ensure-ssh-ufw.sh
	@echo "==> Deploying Quant EDAI stack (image tag=$(IAC_IMAGE_TAG)) to GCP VM via Ansible..."
	@if [ -f infra/iac/00-env.sh ]; then set -a; . ./infra/iac/00-env.sh; set +a; fi; \
	eval "$$(bash infra/iac/refresh-admin-cidr.sh --export)"; \
	PROJECT_ID="$${PROJECT_ID:-$$(terraform -chdir=$(IAC_TF_DIR) output -raw project_id 2>/dev/null || true)}"; \
	if [ -z "$$PROJECT_ID" ] || [ "$$PROJECT_ID" = "your-gcp-project-id" ]; then \
		echo "[ERROR] PROJECT_ID is missing. Run: source infra/iac/00-env.sh"; \
		exit 1; \
	fi; \
	if [ -z "$$ADMIN_CIDR" ]; then \
		echo "[ERROR] admin_cidr is missing after refresh-admin-cidr.sh."; \
		exit 1; \
	fi; \
	VAULT_FLAG="--ask-vault-pass"; \
	if [ -n "$${ANSIBLE_VAULT_PASSWORD_FILE:-}" ] && [ -f "$${ANSIBLE_VAULT_PASSWORD_FILE}" ]; then \
		VAULT_FLAG="--vault-password-file $${ANSIBLE_VAULT_PASSWORD_FILE}"; \
	elif [ -f "$(IAC_VAULT_PASS_DEFAULT)" ]; then \
		VAULT_FLAG="--vault-password-file $(IAC_VAULT_PASS_DEFAULT)"; \
	fi; \
	cd $(IAC_ANSIBLE_DIR) && PROJECT_ID="$$PROJECT_ID" ansible-playbook playbooks/site.yml $$VAULT_FLAG \
		-e "quant_feature_api_tag=$(IAC_IMAGE_TAG)" \
		-e "quant_gcp_project=$$PROJECT_ID" \
		-e "quant_admin_cidr=$$ADMIN_CIDR"

iac-verify: ## Refresh local IPv4 admin_cidr, then verify VM health + Feature API 401/200
	@echo "==> Checking local public IPv4 and syncing admin_cidr before verify..."
	bash infra/iac/refresh-admin-cidr.sh --sync-cloud
	@echo "==> Running Ansible healthcheck playbook on GCP VM..."
	@VAULT_FLAG="--ask-vault-pass"; \
	if [ -n "$${ANSIBLE_VAULT_PASSWORD_FILE:-}" ] && [ -f "$${ANSIBLE_VAULT_PASSWORD_FILE}" ]; then \
		VAULT_FLAG="--vault-password-file $${ANSIBLE_VAULT_PASSWORD_FILE}"; \
	elif [ -f "$(IAC_VAULT_PASS_DEFAULT)" ]; then \
		VAULT_FLAG="--vault-password-file $(IAC_VAULT_PASS_DEFAULT)"; \
	fi; \
	cd $(IAC_ANSIBLE_DIR) && ansible-playbook playbooks/healthcheck.yml $$VAULT_FLAG
	@VM_IP=$$(terraform -chdir=$(IAC_TF_DIR) output -raw vm_external_ip); \
	API_KEY="$${FEATURE_API_KEY:-}"; \
	if [ -z "$$API_KEY" ] && [ -f "$(IAC_VAULT_FILE)" ]; then \
		if head -n 1 "$(IAC_VAULT_FILE)" | grep -q '^\$$ANSIBLE_VAULT;'; then \
			VAULT_FLAG="--ask-vault-pass"; \
			if [ -n "$${ANSIBLE_VAULT_PASSWORD_FILE:-}" ] && [ -f "$${ANSIBLE_VAULT_PASSWORD_FILE}" ]; then \
				VAULT_FLAG="--vault-password-file $${ANSIBLE_VAULT_PASSWORD_FILE}"; \
			elif [ -f "$(IAC_VAULT_PASS_DEFAULT)" ]; then \
				VAULT_FLAG="--vault-password-file $(IAC_VAULT_PASS_DEFAULT)"; \
			fi; \
			API_KEY=$$(ansible-vault view $$VAULT_FLAG "$(IAC_VAULT_FILE)" | awk -F': ' '/^vault_feature_api_key:/ {gsub(/^["'\'']|["'\'']$$/, "", $$2); print $$2}'); \
		else \
			API_KEY=$$(awk -F': ' '/^vault_feature_api_key:/ {gsub(/^["'\'']|["'\'']$$/, "", $$2); print $$2}' "$(IAC_VAULT_FILE)"); \
		fi; \
	fi; \
	if [ -z "$$API_KEY" ]; then \
		echo "[ERROR] Cannot resolve FEATURE_API_KEY from env or $(IAC_VAULT_FILE)."; \
		exit 1; \
	fi; \
	echo "==> Verifying external HTTP endpoints on http://$$VM_IP:8000 ..."; \
	echo "--- 1. GET /health (exempt from auth -> expect 200) ---"; \
	curl -sf "http://$$VM_IP:8000/health" | python3 -m json.tool; \
	echo "--- 2. GET /v1/features/$(IAC_VERIFY_TICKER) without X-API-Key (expect 401) ---"; \
	UNAUTH_CODE=$$(curl -s -o /dev/null -w "%{http_code}" "http://$$VM_IP:8000/v1/features/$(IAC_VERIFY_TICKER)"); \
	echo "    HTTP status without header: $$UNAUTH_CODE"; \
	test "$$UNAUTH_CODE" = "401" || (echo "[ERROR] Expected 401 Unauthorized, got $$UNAUTH_CODE" && exit 1); \
	echo "--- 3. GET /v1/features/$(IAC_VERIFY_TICKER) with X-API-Key (expect 200) ---"; \
	curl -sf -H "X-API-Key: $$API_KEY" "http://$$VM_IP:8000/v1/features/$(IAC_VERIFY_TICKER)" | python3 -m json.tool; \
	echo "==> Live GCP IaC verification PASSED (health 200, unauth 401, auth 200)."

# --- [ Batch B: Cloud Chatbot UI + AgentGateway (OpenAI) + NGINX Ingress ] ---

iac-push-dashboard: ## [Batch B] Build & push standalone linux/amd64 Chatbot UI image (git SHA tag)
	@if [ -z "$(IAC_IMAGE_TAG)" ]; then echo "[ERROR] IAC_IMAGE_TAG is empty (git SHA required)."; exit 1; fi
	@echo "==> Building & pushing linux/amd64 Chatbot UI image (tag=$(IAC_IMAGE_TAG)) to Artifact Registry..."
	@AR_REPO=$$(terraform -chdir=$(IAC_TF_DIR) output -raw artifact_repo_url); \
	REGION=$$(echo "$$AR_REPO" | sed 's/-docker\.pkg\.dev.*//'); \
	echo "    Target image: $$AR_REPO/chatbot-ui:$(IAC_IMAGE_TAG)"; \
	gcloud auth configure-docker "$$REGION-docker.pkg.dev" --quiet; \
	docker buildx build --platform linux/amd64 \
		-f infra/docker/Dockerfile.dashboard \
		-t "$$AR_REPO/chatbot-ui:$(IAC_IMAGE_TAG)" \
		--push .

iac-deploy-chatbot-gke: iac-push-image iac-push-dashboard ## [Batch B] Push images, then deploy Feature API -> AgentGateway -> Chatbot UI -> NGINX Ingress
	@echo "==> Checking local public IPv4 and syncing admin_cidr before Batch B deploy..."
	bash infra/iac/refresh-admin-cidr.sh --sync-cloud
	@echo "==> [Batch B] Deploying GKE stack in strict order (Feature API -> Gateway -> Chatbot UI -> NGINX Ingress)..."
	IAC_IMAGE_TAG=$(IAC_IMAGE_TAG) bash infra/iac/deploy-gke-demo.sh
	bash infra/iac/deploy-llm-gateway-gke.sh
	IAC_IMAGE_TAG=$(IAC_IMAGE_TAG) bash infra/iac/deploy-chatbot-ui-gke.sh
	bash infra/iac/deploy-chatbot-ingress-gke.sh

iac-verify-chatbot: ## [Batch B] Refresh admin_cidr, then verify live GKE pods, HTTPS 401/200/429 & AAPL
	@echo "==> Checking local public IPv4 and syncing admin_cidr before Batch B verify..."
	bash infra/iac/refresh-admin-cidr.sh --sync-cloud
	@echo "==> [Batch B] Running live Chatbot / Gateway / Ingress verification..."
	bash infra/iac/verify-batch-b.sh --live

iac-deploy-vault: ## [Stage 2] Deploy HashiCorp Vault (standalone + K8s Auth + Agent Injector) on GKE Cloud-B
	@echo "==> [Stage 2] Deploying HashiCorp Vault & injecting runtime secrets on GKE..."
	bash infra/iac/deploy-vault-gke.sh

# --- [ Stage 3: Stack C Multi-Agent Platform on GKE (Cloud-C + Dataplane V2) ] ---

iac-push-mcp: ## [Stage 3] Build & push linux/amd64 MCP Server SSE image (git SHA tag)
	@if [ -z "$(IAC_IMAGE_TAG)" ]; then echo "[ERROR] IAC_IMAGE_TAG is empty (git SHA required)."; exit 1; fi
	@AR_REPO=$$(terraform -chdir=$(IAC_TF_DIR) output -raw artifact_repo_url); \
	REGION=$$(echo "$$AR_REPO" | sed 's/-docker\.pkg\.dev.*//'); \
	echo "==> Building & pushing $$AR_REPO/mcp-features:$(IAC_IMAGE_TAG) ..."; \
	gcloud auth configure-docker "$$REGION-docker.pkg.dev" --quiet; \
	docker buildx build --platform linux/amd64 \
		-f infra/docker/Dockerfile.mcp \
		-t "$$AR_REPO/mcp-features:$(IAC_IMAGE_TAG)" \
		--push .

iac-push-retrieval: ## [Stage 3] Build & push linux/amd64 Retrieval + BGE-small + GCS seed image
	@if [ -z "$(IAC_IMAGE_TAG)" ]; then echo "[ERROR] IAC_IMAGE_TAG is empty (git SHA required)."; exit 1; fi
	@AR_REPO=$$(terraform -chdir=$(IAC_TF_DIR) output -raw artifact_repo_url); \
	REGION=$$(echo "$$AR_REPO" | sed 's/-docker\.pkg\.dev.*//'); \
	echo "==> Building & pushing $$AR_REPO/quant-retrieval:$(IAC_IMAGE_TAG) ..."; \
	gcloud auth configure-docker "$$REGION-docker.pkg.dev" --quiet; \
	docker buildx build --platform linux/amd64 \
		-f infra/docker/Dockerfile.retrieval \
		-t "$$AR_REPO/quant-retrieval:$(IAC_IMAGE_TAG)" \
		--push .

iac-push-kserve: ## [Stage 3] Build & push linux/amd64 KServe v2 ML Inference image
	@if [ -z "$(IAC_IMAGE_TAG)" ]; then echo "[ERROR] IAC_IMAGE_TAG is empty (git SHA required)."; exit 1; fi
	@AR_REPO=$$(terraform -chdir=$(IAC_TF_DIR) output -raw artifact_repo_url); \
	REGION=$$(echo "$$AR_REPO" | sed 's/-docker\.pkg\.dev.*//'); \
	echo "==> Building & pushing $$AR_REPO/quant-inference:$(IAC_IMAGE_TAG) ..."; \
	gcloud auth configure-docker "$$REGION-docker.pkg.dev" --quiet; \
	docker buildx build --platform linux/amd64 \
		-f infra/docker/Dockerfile.kserve \
		-t "$$AR_REPO/quant-inference:$(IAC_IMAGE_TAG)" \
		--push .

iac-deploy-rag-backend: ## [Stage 3] Deploy Qdrant + GCS Seed (733 pts) + Retrieval (:8001) + Inference (:8080)
	IAC_IMAGE_TAG=$(IAC_IMAGE_TAG) bash infra/iac/deploy-rag-backend-gke.sh

iac-deploy-stack-c: ## [Stage 3] Deploy MCP Helm --atomic -> AgentGateway MCP/A2A -> kagent -> aregistry -> 3 Agents + NetPol
	IAC_IMAGE_TAG=$(IAC_IMAGE_TAG) bash infra/iac/deploy-stack-c-gke.sh

iac-verify-stack-c: ## [Stage 3] Run live Stack C E2E verification (3 tools, 3 agents, A2A, NetworkPolicy, aregistry)
	bash infra/iac/verify-stack-c.sh

iac-deploy-observability: ## [Stage 4] Deploy Prometheus/Grafana/Loki/Promtail/Jaeger/OTel + 6-UI NGINX Ingress
	bash infra/iac/deploy-observability-gke.sh

iac-verify-observability: ## [Stage 4] Run live Observability + /metrics NetPol + 6-UI HTTPS/401/200/429 + screenshots
	bash infra/iac/verify-stage4-observability.sh

iac-run-ab-test: ## [Stage 5] Run live A/B LLM weighted split (M2-51) & A/B Agent Multi-ModelConfig (M2-50) on GKE
	bash infra/iac/run-ab-testing-gke.sh

iac-teardown-ingress: ## [Batch B] Remove NGINX Ingress & GCP Load Balancer BEFORE running make iac-destroy
	@bash infra/iac/teardown-ingress-gke.sh

# --- [ Cost Guardrail: Teardown & Billable Resource Scan ] ---

iac-destroy: ## Teardown Ingress/LB first, then destroy all Terraform-managed GCP resources (blocked if Jenkins VM exists)
	@if [ "$${FORCE_DESTROY_WITH_JENKINS:-0}" != "1" ]; then \
		JENKINS_FOUND=""; \
		if [ -d "infra/terraform/environments/cicd/.terraform" ]; then \
			JENKINS_FOUND=$$(terraform -chdir=infra/terraform/environments/cicd output -raw jenkins_vm_name 2>/dev/null || true); \
		fi; \
		if [ -z "$$JENKINS_FOUND" ] && command -v gcloud >/dev/null 2>&1; then \
			PROJ="$${PROJECT_ID:-$$(terraform -chdir=$(IAC_TF_DIR) output -raw project_id 2>/dev/null || gcloud config get-value project 2>/dev/null || true)}"; \
			if [ -n "$$PROJ" ] && [ "$$PROJ" != "(unset)" ]; then \
				JENKINS_FOUND=$$(gcloud compute instances list --project="$$PROJ" --filter="name~'quant.*jenkins'" --format="value(name)" 2>/dev/null | head -n 1 || true); \
			fi; \
		fi; \
		if [ -n "$$JENKINS_FOUND" ] && [ "$$JENKINS_FOUND" != "null" ]; then \
			echo "[ERROR] Phát hiện Jenkins VM ('$$JENKINS_FOUND') đang gắn trên quant-edai-vpc — CHẶN make iac-destroy để tránh phá Jenkins/VPC!"; \
			echo "        Để kết thúc phiên demo an toàn mà vẫn giữ Jenkins VM:"; \
			echo "          1) Tắt GKE:  terraform -chdir=$(IAC_TF_DIR) apply -var='enable_gke=false'"; \
			echo "          2) Stop VM:  gcloud compute instances stop quant-edai-app-vm --zone=asia-southeast1-b"; \
			echo "        (Nếu thực sự muốn hủy toàn bộ, hãy destroy environments/cicd trước hoặc đặt FORCE_DESTROY_WITH_JENKINS=1.)"; \
			exit 1; \
		fi; \
	fi
	@echo "==> [Batch B] Teardown NGINX Ingress & Load Balancer before Terraform destroy..."
	bash infra/iac/teardown-ingress-gke.sh
	@echo "==> Destroying Terraform-managed GCP resources in $(IAC_TF_DIR)..."
	terraform -chdir=$(IAC_TF_DIR) destroy

iac-cleanup-check: ## Scan GCP project for forgotten clusters, VMs, disks, IPs, LBs, firewalls & buckets
	@bash scripts/ops/gcp_cleanup_check.sh

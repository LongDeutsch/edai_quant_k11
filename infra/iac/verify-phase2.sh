#!/usr/bin/env bash
# ==============================================================================
# Quant EDAI — IaC Phase 2 Self-Verification Script (GCP Dynamic Inventory)
# ==============================================================================
# Kiểm tra cầu nối Terraform -> Ansible theo Cách 1 (Dynamic Inventory):
#   Offline (mặc định, 0 đồng):
#     1. Tồn tại ansible.cfg, inventory.gcp.yml.example, render-gcp-inventory.sh
#     2. Cú pháp bash của render-gcp-inventory.sh & cú pháp YAML của template
#     3. Plugin google.cloud.gcp_compute khả dụng & ansible.cfg nạp đúng
#     4. Khớp nhãn giữa Terraform compute_vm và inventory.gcp.yml.example
#        (managed_by = ansible, project = quant-edai)
#     5. .gitignore chặn inventory.gcp.yml nhưng cho phép inventory.gcp.yml.example
#   Live (--live, sau khi chạy terraform apply & render-gcp-inventory.sh):
#     6. Chạy ansible-inventory --graph xác nhận truy vấn GCP Compute API thành công
#     7. Nếu phát hiện VM trong nhóm quant_servers -> chạy ansible quant_servers -m ping
#
# Cách dùng:
#   bash infra/iac/verify-phase2.sh          # Kiểm tra offline (0 đồng)
#   bash infra/iac/verify-phase2.sh --live   # Kiểm tra live GCP Dynamic Inventory & SSH ping
# ==============================================================================

set -u

LIVE_MODE=0
if [[ "${1:-}" == "--live" ]]; then
  LIVE_MODE=1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
ANSIBLE_DIR="${REPO_ROOT}/infra/ansible"
TF_VM_MAIN="${REPO_ROOT}/infra/terraform/modules/compute_vm/main.tf"

PASS=0
FAIL=0
WARN=0

ok()   { echo "[OK]   $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }
warn() { echo "[WARN] $1"; WARN=$((WARN + 1)); }

echo "=== 1. Kiểm tra cấu trúc file Giai đoạn 2 (Cách 1: Dynamic Inventory) ==="
for f in \
  "${ANSIBLE_DIR}/ansible.cfg" \
  "${ANSIBLE_DIR}/inventory.gcp.yml.example" \
  "${ANSIBLE_DIR}/scripts/render-gcp-inventory.sh"; do
  if [[ -f "${f}" ]]; then
    ok "File tồn tại: ${f#"${REPO_ROOT}/"}"
  else
    fail "Thiếu file: ${f#"${REPO_ROOT}/"}"
  fi
done

if bash -n "${ANSIBLE_DIR}/scripts/render-gcp-inventory.sh" >/dev/null 2>&1; then
  ok "Cú pháp bash render-gcp-inventory.sh: PASS"
else
  fail "Lỗi cú pháp bash trong render-gcp-inventory.sh"
fi

echo ""
echo "=== 2. Kiểm tra YAML, Ansible Config & Plugin google.cloud.gcp_compute ==="
ANSIBLE_PY="$(ansible --version 2>/dev/null | awk -F'= ' '/python version/ {print $2}' | sed -n 's/.*(\(.*\))/\1/p')"
if [[ -n "${ANSIBLE_PY}" && -x "${ANSIBLE_PY}" ]]; then
  if "${ANSIBLE_PY}" -c "import yaml; d=yaml.safe_load(open('${ANSIBLE_DIR}/inventory.gcp.yml.example')); assert d['plugin']=='google.cloud.gcp_compute'" >/dev/null 2>&1; then
    ok "YAML inventory.gcp.yml.example hợp lệ (plugin: google.cloud.gcp_compute)"
  else
    fail "inventory.gcp.yml.example không hợp lệ hoặc sai plugin"
  fi
else
  fail "Không tìm thấy Python interpreter của Ansible"
fi

if (cd "${ANSIBLE_DIR}" && ansible-config dump --only-changed 2>/dev/null | grep -q "DEFAULT_HOST_LIST.*inventory.gcp.yml"); then
  ok "ansible.cfg nạp đúng DEFAULT_HOST_LIST -> inventory.gcp.yml"
else
  fail "ansible.cfg chưa trỏ DEFAULT_HOST_LIST về inventory.gcp.yml"
fi

if ansible-doc -t inventory google.cloud.gcp_compute >/dev/null 2>&1; then
  ok "Plugin inventory google.cloud.gcp_compute khả dụng"
else
  fail "Không tìm thấy plugin google.cloud.gcp_compute (chạy: ansible-galaxy collection install google.cloud)"
fi

echo ""
echo "=== 3. Kiểm tra khớp Labels (Terraform compute_vm <-> Ansible Dynamic Inventory) ==="
if grep -q 'managed_by = "ansible"' "${TF_VM_MAIN}" \
  && grep -q 'project    = "quant-edai"' "${TF_VM_MAIN}" \
  && grep -q 'labels.managed_by = ansible' "${ANSIBLE_DIR}/inventory.gcp.yml.example" \
  && grep -q 'labels.project = quant-edai' "${ANSIBLE_DIR}/inventory.gcp.yml.example"; then
  ok "Labels khớp 100% giữa Terraform compute_vm và Ansible inventory.gcp.yml"
else
  fail "Lệch labels giữa Terraform compute_vm và Ansible inventory.gcp.yml.example"
fi

echo ""
echo "=== 4. Kiểm tra bảo mật .gitignore ==="
if git -C "${REPO_ROOT}" check-ignore -q "infra/ansible/inventory.gcp.yml"; then
  ok ".gitignore chặn commit infra/ansible/inventory.gcp.yml"
else
  fail ".gitignore CHƯA chặn infra/ansible/inventory.gcp.yml"
fi

if git -C "${REPO_ROOT}" check-ignore -q "infra/ansible/inventory.gcp.yml.example"; then
  fail ".gitignore đang chặn nhầm inventory.gcp.yml.example"
else
  ok ".gitignore cho phép commit infra/ansible/inventory.gcp.yml.example"
fi

if [[ "${LIVE_MODE}" -eq 1 ]]; then
  echo ""
  echo "=== 5. Kiểm tra Live GCP Dynamic Inventory & SSH (--live) ==="
  if [[ ! -f "${ANSIBLE_DIR}/inventory.gcp.yml" ]]; then
    fail "Thiếu infra/ansible/inventory.gcp.yml (chạy: source infra/iac/00-env.sh && bash infra/ansible/scripts/render-gcp-inventory.sh)"
  else
    GRAPH_OUT="$(cd "${ANSIBLE_DIR}" && ansible-inventory --graph 2>&1)"
    GRAPH_RC=$?
    if [[ "${GRAPH_RC}" -eq 0 ]]; then
      ok "ansible-inventory --graph truy vấn GCP API thành công"
      echo "${GRAPH_OUT}"
      if echo "${GRAPH_OUT}" | grep -q "@quant_servers:"; then
        HOST_COUNT="$(cd "${ANSIBLE_DIR}" && ansible quant_servers --list-hosts 2>/dev/null | grep -cE '^[[:space:]]+[^[:space:]]+' || true)"
        if [[ "${HOST_COUNT}" -gt 0 ]]; then
          ok "Phát hiện ${HOST_COUNT} VM trong nhóm @quant_servers — đang kiểm tra SSH ping..."
          if (cd "${ANSIBLE_DIR}" && ansible quant_servers -m ping); then
            ok "SSH ping tới @quant_servers: PONG"
          else
            fail "SSH ping tới @quant_servers thất bại (kiểm tra admin_cidr /32 trong Terraform hoặc đợi 20s cho sshd khởi động)"
          fi
        else
          warn "Chưa có VM RUNNING nào mang label managed_by=ansible & project=quant-edai (hãy chạy terraform apply ở Giai đoạn 1 trước)"
        fi
      else
        warn "Nhóm @quant_servers chưa có host (VM chưa được bật qua terraform apply)"
      fi
    else
      fail "ansible-inventory --graph lỗi khi gọi GCP API:"
      echo "${GRAPH_OUT}"
    fi
  fi
else
  echo ""
  echo "(Bỏ qua kiểm tra live GCP API. Chạy 'bash infra/iac/verify-phase2.sh --live' sau khi render inventory.gcp.yml.)"
fi

echo ""
echo "=== Kết quả Phase 2: ${PASS} đạt / ${FAIL} chưa đạt / ${WARN} cảnh báo ==="
if [[ "${FAIL}" -gt 0 ]]; then
  exit 1
fi

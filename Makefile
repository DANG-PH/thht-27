# Lệnh tắt cho dự án. Gõ `make` để xem danh sách.
SHELL := /bin/bash

# Deploy thủ công từ máy cá nhân: make deploy VPS=root@<ip>
VPS ?=
SSH_KEY ?= ~/.ssh/id_ed25519_vps
APP_PATH ?= /root/thht-27
SSH := ssh -i $(SSH_KEY) -o BatchMode=yes
SCP := scp -i $(SSH_KEY) -o BatchMode=yes

.PHONY: help test build fe web release run stop reset e2e deploy pdf

# Giao diện nằm ở repo riêng thht-27-fe. Mặc định make tự tải bản mới nhất (nhánh main) về .fe/
# (thư mục ẩn, không commit, Go bỏ qua). Build từ bản đang sửa trên máy: make release FE_DIR=../thht-27-fe
FE_REPO ?= https://github.com/DANG-PH/thht-27-fe.git
FE_REF ?= main
FE_DIR ?= .fe

help: ## Liệt kê các lệnh
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-9s %s\n", $$1, $$2}'

test: ## go vet + go test
	go vet ./...
	go test ./...

build: ## Build các chương trình Go vào bin/ (cho máy đang dùng)
	go build -o bin/ ./cmd/...

fe: ## Tải giao diện (repo thht-27-fe, nhánh main) về .fe/ để build
	@if [ "$(FE_DIR)" = ".fe" ]; then \
		if [ -d .fe/.git ]; then git -C .fe fetch -q --depth 1 origin $(FE_REF) && git -C .fe reset -q --hard FETCH_HEAD; \
		else git clone -q --depth 1 --branch $(FE_REF) $(FE_REPO) .fe; fi; \
	fi
	@echo "Giao diện: $(FE_DIR) @ $$(git -C $(FE_DIR) rev-parse --short HEAD)"

web: fe ## Build giao diện Next.js (bản tự chứa) từ repo thht-27-fe
	cd $(FE_DIR) && npm ci --no-audit --no-fund && npm run build

release: web ## Đóng gói release.tar.gz (Go + giao diện) chạy trên VPS Linux amd64
	rm -rf .release && mkdir -p .release/bin
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o .release/bin/ ./cmd/...
	cp -r $(FE_DIR)/.next/standalone .release/web-dist
	cp -r $(FE_DIR)/.next/static .release/web-dist/.next/static
	git -C $(FE_DIR) rev-parse --short HEAD > .release/web-dist/WEB_COMMIT
	tar -czf release.tar.gz -C .release .
	@echo "Đã tạo release.tar.gz ($$(du -h release.tar.gz | cut -f1))"

run: build ## Chạy toàn bộ demo trên máy (Linux/macOS); giao diện chạy từ repo thht-27-fe
	scripts/start-all.sh

stop: ## Dừng demo trên máy
	scripts/stop.sh

reset: ## Xóa dữ liệu demo (queue, nhật ký, CSDL) rồi bật lại – trên VPS: bash scripts/reset-demo.sh --pm2
	scripts/reset-demo.sh

e2e: ## Kiểm thử tích hợp T1–T13 với RabbitMQ thật (xóa dữ liệu demo)
	scripts/e2e.sh

deploy: release ## Deploy thủ công lên VPS: make deploy VPS=root@<ip>
	@test -n "$(VPS)" || { echo "Thiếu VPS, ví dụ: make deploy VPS=root@1.2.3.4"; exit 1; }
	$(SSH) $(VPS) 'test -d $(APP_PATH)/.git || git clone https://github.com/DANG-PH/thht-27.git $(APP_PATH); mkdir -p $(APP_PATH)/.deploy-tmp'
	$(SCP) release.tar.gz $(VPS):$(APP_PATH)/.deploy-tmp/release.tar.gz
	$(SSH) $(VPS) 'set -e; cd $(APP_PATH); git fetch -q origin main; git reset -q --hard origin/main; bash scripts/deploy-remote.sh .deploy-tmp/release.tar.gz'

pdf: ## Xuất báo cáo bìa mẫu, mục lục (reportlab, markdown, beautifulsoup4, pypdf)
	python3 scripts/reportpdf.py

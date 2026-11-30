#!/usr/bin/env bash
# Xóa dữ liệu demo để buổi trình diễn bắt đầu từ số 0: queue và thông điệp (volume RabbitMQ),
# nhật ký logs/, CSDL state/ của Academic và Finance. Không đụng mã nguồn, .env, docs/evidence/.
#
#   scripts/reset-demo.sh          máy cá nhân (tiến trình chạy bằng scripts/start-all.sh)
#   bash scripts/reset-demo.sh --pm2   VPS (tiến trình chạy bằng pm2, namespace thht27)
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" = "--pm2" ]; then
	export NVM_DIR="$HOME/.nvm"
	[ -s "$NVM_DIR/nvm.sh" ] && . "$NVM_DIR/nvm.sh"
	pm2 stop deploy/ecosystem.config.js >/dev/null
	docker compose down -v
	rm -rf logs state
	docker compose up -d --wait
	pm2 startOrReload deploy/ecosystem.config.js --update-env >/dev/null
	pm2 save >/dev/null
else
	scripts/stop.sh || true
	docker compose down -v
	rm -rf logs state
	scripts/start-all.sh
fi
echo "Đã reset dữ liệu demo: queue rỗng, nhật ký và CSDL mới."

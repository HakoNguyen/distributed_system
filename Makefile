# Lệnh thường dùng. Chạy từ gốc repo, trong Git Bash (Windows) hoặc shell Linux/macOS.
# Biến đọc từ .env ở gốc repo (chép từ infra/env/may-<x>.env); đổi file: make up ENV_FILE=...
ENV_FILE ?= .env
COMPOSE = docker compose --env-file $(ENV_FILE) -f infra/compose.yml
# make logs S=relay  (để trống = mọi service); make logs N=200
S ?=
N ?= 100

.PHONY: up down reset ps logs test config check local-up local-down local-reset cut heal pause unpause kill start promote rejoin sync-mode backup db-status chaos-check

# Dựng và chạy mọi container của máy này (máy A thêm redpanda, console, nginx)
up:
	$(COMPOSE) up -d --build

# Dừng, giữ dữ liệu
down:
	$(COMPOSE) down

# Xóa cả dữ liệu rồi dựng lại từ đầu. Làm lại sạch thì chạy trên MỌI máy, máy A trước.
reset:
	$(COMPOSE) down -v
	$(COMPOSE) up -d --build

ps:
	@$(COMPOSE) ps -a

logs:
	@$(COMPOSE) logs --tail=$(N) $(S)

# pytest trong container, trên CSDL test riêng (infra/compose.test.yml). Một thư mục: make test T=tests/replica
T ?=
test:
	docker compose -f infra/compose.test.yml run --rm --build tests pytest $(T)

# ---- 3 node trên MỘT máy (docs/demo.md mục "Chạy trên một máy"); không dùng .env ----
# Mỗi node là một compose project minigo-a/b/c, nối nhau qua docker network minigo-wan
local-up:
	sh scripts/net.sh up

local-down:
	sh scripts/net.sh down

local-reset:
	sh scripts/net.sh down -v
	sh scripts/net.sh up

# make cut N=b: rút mạng node b (gỡ khỏi minigo-wan); make heal N=b: cắm lại
cut:
	sh scripts/net.sh cut $(N)

heal:
	sh scripts/net.sh heal $(N)

# Một máy, K13, K14: "chậm" (pause: vẫn sống, không trả lời) hay "chết" (kill) một container của node N.
# make pause N=b S=branch_api; make unpause N=b S=branch_api; make kill N=a S=nginx; make start N=a S=nginx
pause unpause kill start:
	docker $@ minigo-$(N)-$(S)-1

# Standby CSDL chi nhánh (vòng 7, PT-12; scripts/db.sh). N=<node> khi chạy một máy; máy thật bỏ N.
# make db-status N=b; make sync-mode N=b MODE=sync|async; make promote N=b; make rejoin N=b; make backup N=b
MODE ?=
db-status:
	sh scripts/db.sh status $(N)

sync-mode:
	sh scripts/db.sh sync-mode "$(N)" $(MODE)

promote rejoin backup:
	sh scripts/db.sh $@ $(N)

# Vòng 8: tự chạy 9 kịch bản trên 3 node một máy, đo thời gian gián đoạn, in ĐẠT / KHÔNG ĐẠT (scripts/chaos-check.sh).
# Hệ phải đang chạy sạch (nên make local-reset trước). Một phần: make chaos-check K="k7b k9"
K ?=
chaos-check:
	sh scripts/chaos-check.sh $(K)

# File compose hợp lệ với env mẫu (máy thật và 3 node một máy); không cần .env, không chạy container
config:
	docker compose --env-file infra/env/may-a.env --env-file infra/env/secrets.env.example -f infra/compose.yml config -q
	docker compose --env-file infra/env/may-b.env --env-file infra/env/secrets.env.example -f infra/compose.yml config -q
	docker compose --env-file infra/env/may-c.env --env-file infra/env/secrets.env.example -f infra/compose.yml config -q
	docker compose -f infra/compose.test.yml config -q
	sh scripts/net.sh check

# Chạy trước khi báo xong một vòng
check: config test

.PHONY: install demo serve test audit contract-check mitigate distributed-up distributed-verify distributed-down clean

install:
	python -m pip install -e ".[dev]"

demo:
	python -m apogee demo

serve:
	python -m apogee serve

test:
	python -m pytest -q

audit:
	python -m apogee audit

contract-check:
	python -m apogee contract-check

mitigate:
	python -m apogee mitigate

distributed-up:
	docker compose -f compose.distributed.yaml up -d --build

distributed-verify:
	powershell -ExecutionPolicy Bypass -File infra/distributed/verify.ps1

distributed-down:
	docker compose -f compose.distributed.yaml down

clean:
	python -m apogee clean

.PHONY: install ui test

APP := $(HOME)/Applications/Redrive.app/Contents

install: ui
	cargo build --release --locked
	plutil -lint Info.plist
	mkdir -p "$(APP)/MacOS" "$(HOME)/bin" "$(HOME)/.omp/agent/extensions"
	install -m 644 redrive-continuation.ts "$(HOME)/.omp/agent/extensions/redrive-continuation.ts"
	install -m 644 Info.plist "$(APP)/Info.plist"
	install -m 755 target/release/redrive "$(APP)/MacOS/redrive.new"
	mv -f "$(APP)/MacOS/redrive.new" "$(APP)/MacOS/redrive"
	install -m 755 redrive-launcher "$(HOME)/bin/redrive.new"
	mv -f "$(HOME)/bin/redrive.new" "$(HOME)/bin/redrive"

ui:
	bun install --frozen-lockfile
	bun build app.jsx --outdir dist --production

test: ui
	bun test redrive-continuation.test.ts
	cargo test --locked

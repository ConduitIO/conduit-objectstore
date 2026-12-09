.PHONY: test
test:
	go test $(GOTEST_FLAGS) -race ./...

.PHONY: lint
lint:
	golangci-lint run ./...

# guardmut removes each `// guard:` marked guard and requires its test to fail.
# GUARDMUT is a built tools/guardmut from ConduitIO/conduit (see
# .github/workflows/guardmut.yml for the pinned commit).
.PHONY: guardmut
guardmut:
	$(GUARDMUT) -root . -dirs writer,format,gocloudstore,azurestore,openchecks,schemamap -baseline .github/guardmut-baseline.txt \
		-guards .github/guardmut-guards.txt -parallel 2 -timeout 10m

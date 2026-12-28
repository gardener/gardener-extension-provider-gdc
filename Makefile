# SPDX-FileCopyrightText: 2026 Google LLC
#
# SPDX-License-Identifier: Apache-2.0

export GOFLAGS ?= -mod=mod

REGISTRY                          ?= europe-docker.pkg.dev/gardener-project/public
EXECUTABLE_PROVIDER               := bin/gardener-extension-provider-gdch
EXECUTABLE_ADMISSION              := bin/gardener-extension-admission-gdch
EXECUTABLE_AUTH_PLUGIN            := bin/gdch-sa-auth-plugin
REPO_ROOT                         := $(shell dirname $(realpath $(lastword $(MAKEFILE_LIST))))
IMAGE_REPOSITORY_PROVIDER         ?= $(REGISTRY)/gardener-extension-provider-gdch
IMAGE_REPOSITORY_ADMISSION        ?= $(REGISTRY)/gardener-extension-admission-gdch
IMAGE_REPOSITORY_AUTH_PLUGIN      ?= $(REGISTRY)/gdch-sa-auth-plugin
VERSION                           ?= $(shell cat $(REPO_ROOT)/VERSION)
IMAGE_TAG                         ?= $(VERSION)
TARGET_PLATFORMS                  ?=
DOCKER_PLATFORM_ARGS              := $(if $(TARGET_PLATFORMS),--platform=$(TARGET_PLATFORMS),)

#########################################
# Tools                                 #
#########################################

TOOLS_DIR     := .tools
TOOLS_BIN_DIR := $(TOOLS_DIR)/bin
export PATH   := $(abspath $(TOOLS_BIN_DIR)):$(PATH)

GOIMPORTS      := $(TOOLS_BIN_DIR)/goimports
GOLANGCI_LINT  := $(TOOLS_BIN_DIR)/golangci-lint
GINKGO         := $(TOOLS_BIN_DIR)/ginkgo

GOIMPORTS_VERSION     ?= v0.53.0
GOLANGCI_LINT_VERSION ?= v2.16.0
GINKGO_VERSION        ?= v2.28.1

$(GOIMPORTS):
	@mkdir -p $(TOOLS_BIN_DIR)
	GOBIN=$(abspath $(TOOLS_BIN_DIR)) go install golang.org/x/tools/cmd/goimports@$(GOIMPORTS_VERSION)

$(GOLANGCI_LINT):
	@mkdir -p $(TOOLS_BIN_DIR)
	GOBIN=$(abspath $(TOOLS_BIN_DIR)) CGO_ENABLED=1 go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

$(GINKGO):
	@mkdir -p $(TOOLS_BIN_DIR)
	GOBIN=$(abspath $(TOOLS_BIN_DIR)) go install github.com/onsi/ginkgo/v2/ginkgo@$(GINKGO_VERSION)

.PHONY: all
all: build-local test

.PHONY: tidy
tidy:
	@go mod tidy

.PHONY: clean
clean:
	@rm -rf $(EXECUTABLE_PROVIDER) $(EXECUTABLE_ADMISSION) $(EXECUTABLE_AUTH_PLUGIN) bin/ $(TOOLS_DIR)

.PHONY: generate
generate:
	@echo "Generating DeepCopy code..."
	@go tool controller-gen object:headerFile="hack/boilerplate.go.txt" paths="./pkg/apis/config/...;./pkg/apis/gdc/..."
	@echo "Generating Defaulter code..."
	@go tool defaulter-gen --go-header-file="hack/boilerplate.go.txt" --output-file "zz_generated.defaults.go" ./pkg/apis/config/v1alpha1 ./pkg/apis/gdc/v1alpha1
	@echo "Generating Conversion code..."
	@go tool conversion-gen --go-header-file="hack/boilerplate.go.txt" --output-file "zz_generated.conversion.go" ./pkg/apis/config/v1alpha1 ./pkg/apis/gdc/v1alpha1

.PHONY: check
check: generate format $(GOLANGCI_LINT)
	@echo "Running golangci-lint..."
	@$(GOLANGCI_LINT) run --config=./.golangci.yaml ./cmd/... ./pkg/... ./gdc/... ./gdc-sa-auth-plugin/...
	@echo "Running go vet..."
	@go vet ./cmd/... ./pkg/... ./gdc/... ./gdc-sa-auth-plugin/... ./integration/...

.PHONY: format
format: $(GOIMPORTS)
	@$(GOIMPORTS) -l -w -local github.com/gardener/gardener-extension-provider-gdc ./cmd ./pkg ./gdc ./gdc-sa-auth-plugin ./integration

.PHONY: build-local
build-local:
	@CGO_ENABLED=1 go build -o $(EXECUTABLE_PROVIDER) \
	    -race \
	    -ldflags "-X main.Version=$(VERSION)-$(shell git rev-parse HEAD)" \
	    ./cmd/gardener-extension-provider-gdc
	@CGO_ENABLED=1 go build -o $(EXECUTABLE_ADMISSION) \
	    -race \
	    -ldflags "-X main.Version=$(VERSION)-$(shell git rev-parse HEAD)" \
	    ./cmd/gardener-extension-admission-gdc
	@CGO_ENABLED=1 go build -o $(EXECUTABLE_AUTH_PLUGIN) \
	    -race \
	    -ldflags "-X main.Version=$(VERSION)-$(shell git rev-parse HEAD)" \
	    ./gdc-sa-auth-plugin/cmd

.PHONY: release
release: $(EXECUTABLE_PROVIDER) $(EXECUTABLE_ADMISSION) $(EXECUTABLE_AUTH_PLUGIN)

# LDFLAGS_RELEASE:
#   -s -w  strip symbol table and DWARF (smaller binary; no debuggability loss vs -w alone)
LDFLAGS_RELEASE ?= -s -w

# GOFLAGS_RELEASE:
#   -trimpath      remove absolute paths from binaries (reproducible builds).
#   -buildvcs=false suppress VCS stamping (source tree in the Docker builder has no .git).
GOFLAGS_RELEASE ?= -trimpath -buildvcs=false

$(EXECUTABLE_PROVIDER): FORCE
	@CGO_ENABLED=0 go build $(GOFLAGS_RELEASE) -o $@ -ldflags '$(LDFLAGS_RELEASE) -X main.Version=$(VERSION)' ./cmd/gardener-extension-provider-gdc

$(EXECUTABLE_ADMISSION): FORCE
	@CGO_ENABLED=0 go build $(GOFLAGS_RELEASE) -o $@ -ldflags '$(LDFLAGS_RELEASE) -X main.Version=$(VERSION)' ./cmd/gardener-extension-admission-gdc

$(EXECUTABLE_AUTH_PLUGIN): FORCE
	@CGO_ENABLED=0 go build $(GOFLAGS_RELEASE) -o $@ -ldflags '$(LDFLAGS_RELEASE) -X main.Version=$(VERSION)' ./gdc-sa-auth-plugin/cmd

.PHONY: FORCE
FORCE:

.PHONY: test unittests
test: unittests
unittests: $(GINKGO)
	@go test -race -timeout=3m ./pkg/... ./gdc/... ./gdc-sa-auth-plugin/... ./cmd/... ./imagevector/...

.PHONY: test-integration
test-integration:
	@./scripts/ci-integration-test.sh

.PHONY: test-ci-scripts
test-ci-scripts:
	@bash ./scripts/ci-common_test.sh

.PHONY: docker-image-provider
docker-image-provider:
	@docker build $(DOCKER_PLATFORM_ARGS) -t $(IMAGE_REPOSITORY_PROVIDER):$(IMAGE_TAG) -f Dockerfile --target gardener-extension-provider-gdch .

.PHONY: docker-images
docker-images: docker-image-provider
	@docker build $(DOCKER_PLATFORM_ARGS) -t $(IMAGE_REPOSITORY_ADMISSION):$(IMAGE_TAG) -f Dockerfile --target gardener-extension-admission-gdch .
	@docker build $(DOCKER_PLATFORM_ARGS) -t $(IMAGE_REPOSITORY_AUTH_PLUGIN):$(IMAGE_TAG) -f Dockerfile --target gdch-sa-auth-plugin .

.PHONY: help
help: ## Display available targets
	@echo "Gardener Extension Provider GDC Build System"
	@echo "============================================"
	@echo "Available make targets:"
	@echo "  make format                - Formats all Go source files with goimports"
	@echo "  make check                 - Runs code linters (golangci-lint, go vet)"
	@echo "  make test                  - Runs unit test suite across all packages"
	@echo "  make unittests             - Alias for test"
	@echo "  make test-integration      - Runs presubmit integration tests against GDC"
	@echo "  make test-ci-scripts       - Runs the tests of the CI helper scripts (scripts/ci-common.sh)"
	@echo "  make build-local           - Builds binaries locally in current environment"
	@echo "  make release               - Builds cross-compiled release binaries"
	@echo "  make docker-image-provider - Builds provider Docker image"
	@echo "  make docker-images         - Builds multi-stage Docker images (TARGET_PLATFORMS=linux/amd64)"
	@echo "  make tidy                  - Runs go mod tidy"
	@echo "  make clean                 - Cleans built binaries and tools cache"

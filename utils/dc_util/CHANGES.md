# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Critical Fixes

- **CRITICAL: PostStart Hook Fail-Safe Implementation**
  - **Issue**: PostStart hooks that return non-zero exit codes cause Kubernetes to kill and restart pods indefinitely
  - **Root Cause**: Multiple error conditions in `handleResetRouting()` were returning errors instead of allowing pod startup
  - **Impact**: During cluster formation or when Kubernetes API is unavailable, pods would enter CrashLoopBackOff
  - **Solution**: Made postStart hook completely fail-safe - all error conditions now log and return `nil` (success)
  - **Fail-Safe Points**:
    - Kubernetes config creation failures
    - Kubeconfig loading failures
    - Kubernetes client creation failures
    - Namespace retrieval failures
    - Invalid hostname format detection
    - StatefulSet retrieval failures
    - Cluster readiness check failures
    - SQL execution failures (already was safe)
  - **Behavior**: All failures log with "allowing pod startup" message and never prevent container from starting
  - **Benefits**: Eliminates circular dependency where pods can't start because postStart hook waits for cluster formation, but cluster can't form because pods won't start

### Added

- **Routing Ownership Label**: `dc-util-routing-owner`, written by crate-operator
  - Value is `operator-<unix seconds>`; crate-operator writes it before each pod it restarts
  - While the label is present and fresh, dc_util does not write
    `cluster.routing.allocation.enable`, does not create the lock file, and does not reset the
    setting in postStart
  - postStart keeps an existing lock file in that case: the value behind it comes from a preStop
    that ran before the operator took the setting, and a later postStart must still reset it
  - dc_util ignores the label after 2 hours, so an operator that stops mid-restart cannot keep the
    allocation of replicas disabled
  - Gives one owner per restart: dc_util owns pod-level restarts, the operator owns the restarts it
    drives itself (crate/cloud#3054)

- **Persistent Logging**: Dual logging to both STDOUT and persistent file with automatic rotation
  - New `--log-file` CLI flag (default: `/resource/heapdump/dc_util.log`)
  - Automatic file rotation when approaching 1MB to prevent disk space issues
  - Failsafe design - continues STDOUT logging even if file logging fails
  - Essential for debugging Kubernetes lifecycle hooks where container logs may not be accessible
  - Creates directory structure if it doesn't exist

- **PostStart Hook Detection**: Intelligent detection of StatefulSet PostStart hooks
  - Automatically scans StatefulSet containers for PostStart hooks with `dc_util --reset-routing`
  - Prevents routing allocation changes when no PostStart hook exists to reset them
  - Solves historical issue where `NEW_PRIMARIES` routing allocation could not be reliably reset
  - Supports both single dash (`-reset-routing`) and double dash (`--reset-routing`) flag formats
  - Precise word boundary matching prevents false positives from similar flag names
  - Logs clear messages when PostStart hooks are found or missing

- **Single Node Cluster Detection**: Automatic detection and handling of single node clusters
  - Detects when StatefulSet has exactly 1 replica and skips decommission
  - Prevents unnecessary overhead and potential failures in single node deployments
  - Clear logging explains why decommission was skipped
  - Maintains existing behavior for multi-node clusters (≥2 replicas)

- **Configurable Lock File Path**: New `--lock-file` CLI flag
  - Default: `/resource/heapdump/dc_util.lock`
  - Allows customization for different deployment scenarios
  - All lock file operations now use configurable path

- **Enhanced Flag Support**: Improved command-line flag handling
  - Both `-reset-routing` and `--reset-routing` formats now supported
  - Maintains backward compatibility with existing deployments
  - Better error handling and validation

- **Multi-Architecture Support**: Automatic CPU architecture detection in hook configurations
  - Hook examples now include automatic detection of x86_64/amd64 and aarch64/arm64 architectures
  - Downloads appropriate binary based on detected architecture (`dc_util-linux-amd64` or `dc_util-linux-arm64`)
  - Eliminates need for separate configuration files for different node architectures
  - Graceful error handling for unsupported architectures

### Fixed

- **`--reset-routing` ignored `--proto`**
  - The postStart reset always used `https`, so it failed on clusters without TLS and left the
    routing allocation that the preStop hook had set

- **PostStart reset left a transient value behind**
  - The reset was `SET GLOBAL TRANSIENT "cluster.routing.allocation.enable" = 'all'`, which is a
    write and not a reset, so a transient entry stayed after the restart
  - A transient value has precedence over a persistent value, so the entry hid the persistent value
    that crate-operator writes for its own restarts, and the operator's protection did not apply
  - The reset is now `RESET GLOBAL cluster.routing.allocation.enable`, which clears both levels
  - Safe only together with the ownership label below: without it, a reset in one pod's postStart
    would clear the value the operator holds for the pods that come after (crate/cloud#3054)

- **Build produced no binaries and reported success**
  - `go.mod` moved to `go 1.25.0` on 2026-07-28; `deploy/Dockerfile.multi` still pinned
    `golang:1.23-alpine`, and the official images set `GOTOOLCHAIN=local`, so the compile failed
  - `compile-binaries.sh` logged the error, continued, wrote the version index and exited 0, so the
    fileserver image built and pushed cleanly with an empty binary directory
  - Every pod's preStop hook would then 404 on the download and skip decommission silently, since
    the hook ends in `|| true`
  - The script now exits non-zero when any version fails, and the build summary reports `MISSING`
    instead of a blank size
- **Builder stage pinned to `$BUILDPLATFORM`** - the binaries are cross-compiled with `GOOS`/`GOARCH`,
  so forcing the whole build to the target platform put the Go toolchain under emulation, where it
  segfaults on an arm64 host
- **`--platform` on the Makefile's docker targets** (default `linux/amd64`) - the fileserver runs on
  amd64 nodes, and an arm64 build host silently produced an image that cannot exec there

### Changed

- **Default PreStop Routing Allocation**: `new_primaries` -> `primaries`
  - `new_primaries` also blocks a returning node from recovering its own primaries from disk, so
    the cluster stays yellow until the PostStart reset lands
  - Matches the CrateDB rolling-upgrade recommendation (crate/crate#19751)
  - `new_primaries` remains a valid `dc-util-pre-stop-routing-allocation` value

- **Routing Allocation Logic**: Enhanced PreStop process with PostStart hook detection
  - Routing allocation changes now only occur when corresponding PostStart hook exists
  - Prevents permanent cluster misconfiguration in deployments without PostStart hooks
  - More intelligent decision making based on actual StatefulSet configuration

- **Lock File Creation**: Now conditional on dc_util sending the routing allocation statement
  - Was created on every preStop, also when the routing allocation was not changed
  - The lock file is the only signal that makes postStart reset the setting, so one without a
    change made postStart clear a value from a different owner (crate/cloud#3054)
  - Created before the statement, not after a successful response: an error can also come from the
    response, and a value that is set without a lock file stays after the restart

- **Replica Count Handling**: Early replica count check moved to beginning of decommission process
  - Zero replicas (scaled down): Immediately skips all operations including SQL and lock file creation
  - Single replica: Immediately skips all operations to prevent failures and unnecessary overhead
  - Multiple replicas: Proceeds with normal decommission process
  - Prevents routing allocation SQL, lock file creation, and timeout calculations for single-node scenarios
  - Better log messages explaining the decision for each scenario

- **PostStart Hook Optimization**: Early replica count check in `handleResetRouting()`
  - Replica count check moved to very beginning of function (after lock file check)
  - Zero replicas: "cluster is scaled down/suspended" - removes lock file and exits
  - Single replica: "single node cluster" - removes lock file and exits
  - 2+ replicas: Proceeds with routing allocation reset operations
  - Prevents unnecessary cluster readiness checks and SQL operations for single-node deployments
  - Cleaner logic flow and more predictable behavior

- **Main Decommission Optimization**: Early replica count check in `run()` function
  - Replica count check moved immediately after StatefulSet retrieval
  - Zero replicas: Exits before any SQL operations, lock file creation, or timeout calculations
  - Single replica: Exits before any SQL operations, lock file creation, or timeout calculations
  - 2+ replicas: Proceeds with full decommission process
  - Eliminates unnecessary routing allocation changes and lock file operations for single-node scenarios
  - Significantly improves efficiency and reduces log noise for scaled-down or single-node clusters

- **Function Signatures**: Updated internal functions to support configurable paths
  - `createLockFile()` now accepts lock file path parameter
  - `removeLockFile()` now accepts lock file path parameter
  - `lockFileExists()` now accepts lock file path parameter
  - `handleResetRouting()` now accepts lock file path parameter

### Improved

- **Logging Experience**: Comprehensive logging improvements
  - All log messages now appear in both STDOUT and persistent file
  - Better visibility into hook execution for debugging
  - Historical logs available even after pod restarts
  - Easier troubleshooting and operations monitoring

- **Documentation**: Extensively updated README.md
  - Added "Recent Updates" section highlighting new features
  - New "Replica Count Logic" section with examples
  - Updated CLI parameter table with new flags
  - Enhanced "PostStart Hook Detection" documentation
  - Added complete "Persistent Logging" section with usage examples
  - Updated sample logs sections to reflect new capabilities
  - All hook configuration examples now include automatic architecture detection
  - Clear separation between basic (preStop only) and complete (both hooks) configurations

- **Testing**: Comprehensive test coverage for all new features
  - `TestHasPostStartHookWithResetRouting`: PostStart hook detection with various scenarios
  - `TestPostStopRoutingAllocationIntegration`: Integration tests for routing allocation logic
  - `TestLoggingIntegration`: Dual logging functionality verification
  - `TestLogRotation`: File rotation behavior validation
  - `TestSingleNodeClusterBehavior`: Single node cluster detection tests
  - `TestReplicaCountBehavior`: Comprehensive replica count handling tests
  - All existing tests updated to work with new function signatures

### Technical Details

- **New CLI Flags**:
  - `--log-file string`: Path to persistent log file (default: `/resource/heapdump/dc_util.log`)
  - `--lock-file string`: Path to lock file (default: `/resource/heapdump/dc_util.lock`)

- **New Functions**:
  - `setupLogging(logFile string)`: Configures dual logging with rotation
  - `hasPostStartHookWithResetRouting(statefulSet *appsv1.StatefulSet)`: PostStart hook detection
  - Enhanced replica count logic in main decommission flow

- **Dependencies**: Added `path/filepath` import for directory handling

### Log Message Examples

```bash
# PostStart hook detection
Decommissioner: No postStart hook with dc_util --reset-routing or -reset-routing found, skipping pre-stop routing allocation change

# Single node cluster detection
Decommissioner: Single node cluster detected (replicas=1) -- Skipping decommission

# Architecture detection in hooks
ARCH=$(uname -m)
case $ARCH in
  x86_64) BINARY_ARCH="amd64" ;;
  aarch64) BINARY_ARCH="arm64" ;;
  *) echo "Unsupported architecture: $ARCH"; exit 1 ;;
esac
curl -sLO https://example.com/dc_util-linux-${BINARY_ARCH}

# Persistent logging
Decommissioner: 2025/10/17 15:02:38 Using kubeconfig from /Users/walter/.kube/config
# (Same message appears in both STDOUT and /resource/heapdump/dc_util.log)
```

### Backward Compatibility

- All existing CLI flags and behavior remain unchanged
- Existing StatefulSet configurations continue to work without modification
- New features are opt-in via CLI flags or automatic detection
- No breaking changes to existing functionality

### Benefits

- **For Operations**: Persistent logs make debugging Kubernetes hooks significantly easier
- **For Development**: Enhanced testing capabilities with better dry-run logging
- **For Reliability**: Prevents cluster misconfigurations and single node failures
- **For Maintenance**: Clear logging and automatic file rotation reduce operational overhead
- **For Multi-Architecture**: Automatic architecture detection ensures compatibility across heterogeneous Kubernetes clusters

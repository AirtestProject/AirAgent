#!/usr/bin/env pwsh
# Build the unified QA Agent image (Windows counterpart of build.sh).
#
# Usage:
#   .\deploy\docker\build.ps1
#   $env:QA_AGENT_VERSION = '0.1.0'; .\deploy\docker\build.ps1
#   $env:REGISTRY = 'registry.example.com'; .\deploy\docker\build.ps1
#   $env:PLATFORM = 'linux/amd64'; .\deploy\docker\build.ps1
#
# Environment variables mirror build.sh:
#   REGISTRY, IMAGE, QA_AGENT_VERSION, PLATFORM, NO_CACHE,
#   FRONTEND_BUILD_CONFIGURATION, NODE_MAX_OLD_SPACE_SIZE
#
# The image is tagged <REGISTRY>/<IMAGE>:<QA_AGENT_VERSION>. Without REGISTRY the tag
# stays on Docker Hub, so the default build is docker.io/qa-agent:latest, the fully
# qualified form of qa-agent:latest.
#
# Extra arguments are forwarded to docker build.

[CmdletBinding()]
param(
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$DockerArguments
)

$ErrorActionPreference = 'Stop'

function Fail([string]$Message) {
    [Console]::Error.WriteLine($Message)
    exit 2
}

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$registry = if ($env:REGISTRY) { $env:REGISTRY } else { 'docker.io' }
$image = if ($env:IMAGE) { $env:IMAGE } else { 'qa-agent' }
$version = if ($env:QA_AGENT_VERSION) { $env:QA_AGENT_VERSION } else { 'latest' }
$frontendConfiguration = if ($env:FRONTEND_BUILD_CONFIGURATION) { $env:FRONTEND_BUILD_CONFIGURATION } else { 'production' }
$nodeHeap = if ($env:NODE_MAX_OLD_SPACE_SIZE) { $env:NODE_MAX_OLD_SPACE_SIZE } else { '16384' }

# REGISTRY is a registry host, optionally followed by a namespace path. A scheme
# would produce an invalid image reference, so reject it here with a clear message.
if ($registry.Contains('://')) {
    Fail "REGISTRY must not include a URL scheme: $registry"
}

# Tolerate trailing slashes, which would otherwise yield "registry.example.com//".
$registry = $registry.TrimEnd('/')
if (-not $registry) {
    Fail 'REGISTRY must not be empty; it defaults to docker.io'
}

# IMAGE may already be registry-qualified, which takes precedence over REGISTRY. As
# in docker references, a first path component with a dot or a port, or "localhost",
# marks a registry.
$imageHasRegistry = $false
if ($image.Contains('/')) {
    $firstSegment = $image.Split('/')[0]
    if ($firstSegment.Contains('.') -or $firstSegment.Contains(':') -or $firstSegment -eq 'localhost') {
        $imageHasRegistry = $true
    }
}
if (-not $imageHasRegistry) {
    $image = '{0}/{1}' -f $registry, $image
}

$revision = 'unknown'
try {
    $detectedRevision = git -C $repoRoot rev-parse --short HEAD 2>$null
    if ($detectedRevision) { $revision = $detectedRevision }
} catch {
    # git is not installed; keep the placeholder revision.
}

$dockerArgs = @(
    'build'
    '--file', 'deploy/docker/Dockerfile'
    '--tag', "${image}:$version"
    '--build-arg', "VERSION=$version"
    '--build-arg', "VCS_REF=$revision"
    '--build-arg', "FRONTEND_BUILD_CONFIGURATION=$frontendConfiguration"
    '--build-arg', "NODE_MAX_OLD_SPACE_SIZE=$nodeHeap"
)

if ($env:PLATFORM) { $dockerArgs += @('--platform', $env:PLATFORM) }
if ($env:NO_CACHE -eq '1') { $dockerArgs += '--no-cache' }
if ($DockerArguments) { $dockerArgs += $DockerArguments }
$dockerArgs += '.'

Write-Host "Building ${image}:$version (revision $revision)"
Write-Host "Context: $repoRoot"

# The Dockerfile depends on BuildKit features (cache mounts, --chmod).
$env:DOCKER_BUILDKIT = '1'

# Run from the repository root with a relative Dockerfile path so BuildKit
# resolves the context-root .dockerignore consistently.
Set-Location -LiteralPath $repoRoot
& docker @dockerArgs
exit $LASTEXITCODE

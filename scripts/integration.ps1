# The service and the tests share loopback only. No published ports or external network.
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$image = if ($env:FG_BUILD_IMAGE) { $env:FG_BUILD_IMAGE } else { 'flowgate-integration:local' }
$zk = docker run --rm -d --network none -e ZOO_ADMINSERVER_ENABLED=false zookeeper:3.9.3
if ($LASTEXITCODE -ne 0 -or $zk -notmatch '^[0-9a-f]{64}$') { throw 'ZooKeeper failed to start' }
try {
    docker run --rm --network "container:$zk" --mount "type=bind,source=$root,target=/src,readonly" `
        $image sh scripts/check.sh -DFLOWGATE_ZK=ON -DFLOWGATE_REDIS=ON
    if ($LASTEXITCODE -ne 0) { throw 'Integration tests failed' }
} finally {
    docker stop --time 3 $zk | Out-Null
}

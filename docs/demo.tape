# Démo du README : docs/demo.gif, générée par vhs (Charm), dans son image Docker officielle épinglée par
# digest, avec redis-tools (redis-cli, redis-benchmark) installé dans ce conteneur jetable :
#   docker run --rm -v "$PWD":/vhs -v <binaire kv-go>:/demo/kv-go:ro --entrypoint bash \
#     ghcr.io/charmbracelet/vhs@sha256:7aeb3b71e4bb872e0177b6945a622c252ee9ced46b7a0007ede1b96c557799ca \
#     -c 'apt-get update -qq && apt-get install -y -qq redis-tools >/dev/null && vhs docs/demo.tape'
Output docs/demo.gif
Set Shell bash
Set FontSize 18
Set Width 1200
Set Height 640
Set Padding 20
Set Theme "Dracula"
Set TypingSpeed 35ms

Hide
Type "mkdir -p /tmp/kv && cd /tmp/kv && export LANG=C.UTF-8 PS1='$ ' && clear" Enter
Show

Type "/demo/kv-go 2>journal.log &" Enter
Sleep 1s
Type "redis-cli -p 6380 SET salut monde EX 60" Enter
Sleep 600ms
Type "redis-cli -p 6380 TTL salut" Enter
Sleep 600ms
Type "redis-cli -p 6380 INCR visites; redis-cli -p 6380 INCR visites" Enter
Sleep 1500ms
Type "# arrêt, puis redémarrage : le journal AOF est rejoué" Enter
Type "kill %1; sleep 1; /demo/kv-go 2>journal.log &" Enter
Sleep 2s
Type "redis-cli -p 6380 GET visites" Enter
Sleep 2s
Hide
Type "clear" Enter
Show
Type "redis-benchmark -p 6380 -t set,get -n 50000 -q" Enter
Sleep 8s
Type "redis-benchmark -p 6380 -t set,get -n 200000 -P 16 -q" Enter
Sleep 9s

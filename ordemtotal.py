from constMP import *
import heapq
import time
import multicast

# Multicast totalmente ordenado com relogios logicos de Lamport (van Steen e
# Tanenbaum, Cap. 5). Fica entre o multicast.py (FIFO e confiavel) e a aplicacao.
#
# Regras:
#  1. Cada comando sai com o timestamp de Lamport do remetente: ('CMD', ts, seq, comando).
#  2. Quem recebe um comando coloca numa fila ordenada por (ts, remetente) e avisa
#     todos do seu relogio, ja adiantado: ('CLOCK', ts).
#  3. O primeiro da fila, com timestamp T, e entregue quando ja chegou de TODOS os
#     peers alguma mensagem com timestamp >= T. Como o fluxo de cada peer e FIFO e
#     os timestamps dele so crescem, nada que ainda venha pode passar na frente.
#
# Todos os peers ordenam pela mesma chave (ts, remetente), entao aplicam os comandos
# na mesma ordem. Nao ha coordenador.
#
# Com ORDERING = 'fifo' o comando e entregue assim que chega, sem fila e sem CLOCK:
# e o comportamento da Parte 2, mantido para comparar.

myId = None
peers = []
currentRound = None
deliverHandler = None   # deliverHandler(remetente, seq, comando, ts)

clock = 0       # relogio de Lamport deste peer
queue = []      # heap de (ts, remetente, seq, comando) ainda nao entregues
lastTs = {}     # remetente -> maior timestamp ja recebido dele nesta rodada
delivered = 0

def init(handler):
  global deliverHandler
  deliverHandler = handler

# Chamada antes do READY: nenhum comando da rodada chega antes disso.
# ordering vem do servidor no Start, para todos os peers usarem a mesma ordem.
def startRound(r, myself, peerList, ordering):
  global currentRound, myId, peers, clock, delivered, ORDERING
  with multicast.lock:
    ORDERING = ordering
    currentRound = r
    myId = myself
    peers = peerList
    clock = 0
    delivered = 0
    del queue[:]
    lastTs.clear()

# Envia um comando da aplicacao a todos os peers
def broadcast(seq, cmd):
  global clock
  # o lock garante que a ordem no fluxo do multicast e a mesma dos timestamps
  with multicast.lock:
    clock = clock + 1
    multicast.sendData(currentRound, myId, ('CMD', clock, seq, cmd), peers)

# Chamada pelo multicast.py (com o lock) a cada mensagem, em ordem FIFO por remetente
def onMessage(r, sender, content):
  global clock
  if r != currentRound:
    return
  ts = content[1]
  clock = max(clock, ts) + 1
  lastTs[sender] = ts
  if content[0] == 'CMD':
    (seq, cmd) = (content[2], tuple(content[3]))
    if ORDERING == 'fifo':
      deliver(ts, sender, seq, cmd)
      return
    heapq.heappush(queue, (ts, sender, seq, cmd))
    # o proprio CMD ja informa aos outros o relogio de quem o enviou
    if sender != myId:
      clock = clock + 1
      multicast.sendData(r, myId, ('CLOCK', clock), peers)
  while queue and all(lastTs.get(p, 0) >= queue[0][0] for p in range(N)):
    deliver(*heapq.heappop(queue))

def deliver(ts, sender, seq, cmd):
  global delivered
  delivered = delivered + 1
  deliverHandler(sender, seq, cmd, ts)

# A rodada termina quando os N*nMsgs comandos foram entregues
def waitRoundEnd(nMsgs):
  while delivered < N * nMsgs:
    time.sleep(0.01)

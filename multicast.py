from socket import *
from constMP import *
import threading
import random
import time
import heapq
import json

# Camada de comunicacao do peer: multicast UDP confiavel (ACK e reenvio) com entrega
# em ordem FIFO por remetente, e perda e atraso simulados.
# Ela nao sabe o que as mensagens significam: cada mensagem de dados leva um conteudo
# que ela so repassa a camada de cima (ordemtotal.py).
#
# Cada peer tem, por rodada, um unico fluxo de mensagens numeradas (seq = 0, 1, 2...).
# Tudo o que a camada de cima envia passa por esse fluxo, entao todo destino recebe
# as mensagens de um remetente na ordem em que ele enviou. A ordem total depende disso.

# Endereco UDP deste peer, como foi registrado no group manager.
# Vai dentro dos ACKs para o remetente saber quem confirmou.
myUdpAddr = None

# Funcao chamada a cada mensagem entregue: deliverHandler(rodada, remetente, conteudo).
# E chamada com o lock adquirido.
deliverHandler = None

# Estado de cada rodada, indexado pelo numero da rodada. Fica em dicionarios
# porque um peer pode receber o READY de uma rodada antes de ele mesmo
# receber o sinal de inicio dela.
readyFrom = {}   # rodada -> peers que ja mandaram READY
outSeq = {}      # rodada -> proximo seq que este peer vai usar
nextSeq = {}     # rodada -> {remetente: proximo seq esperado desse remetente}
holdBack = {}    # rodada -> {remetente: {seq: conteudo}} que chegaram antes da hora

# Mensagens enviadas que ainda nao foram confirmadas:
# (endereco do destino, rodada, seq) -> [mensagem, hora do ultimo envio]
pending = {}

# Contadores da rodada atual
packetsSent = 0       # pacotes UDP enviados (inclui ACKs e reenvios)
retransmissions = 0
simulatedLosses = 0   # pacotes descartados de proposito (LOSS_RATE)

# A thread que recebe, a que reenvia e a principal mexem nessas estruturas. A camada
# de cima usa o mesmo lock (por isso reentrante), para que escolher o timestamp de uma
# mensagem e o numero dela no fluxo seja um passo so.
lock = threading.RLock()

# UDP socket to send and receive data messages.
# O mesmo socket envia e recebe para que o ACK, que e enviado de volta
# para o endereco de origem da mensagem, chegue na thread que recebe.
udpSocket = None

# Pacotes esperando o atraso simulado: heap de (hora de sair, contador, pacote, destino)
delayed = []
delayedCount = 0
delayedCond = threading.Condition()

def createRound(r):
  # chamada com o lock ja adquirido
  if r not in readyFrom:
    readyFrom[r] = set()
    outSeq[r] = 0
    nextSeq[r] = {}
    holdBack[r] = {}

# Prepara o estado da rodada r (o peer chama quando recebe o sinal de inicio)
def startRound(r):
  global packetsSent, retransmissions, simulatedLosses
  packetsSent = 0
  retransmissions = 0
  simulatedLosses = 0
  with lock:
    createRound(r)

# Todo pacote UDP sai por aqui. Com NET_DELAY_MAX > 0, cada pacote espera um tempo
# aleatorio antes de sair, como numa rede com latencia variavel. Assim os pacotes
# de remetentes diferentes (e ate os do mesmo remetente) chegam em ordens diferentes
# em cada destino, mesmo com todos os peers na mesma maquina.
def sendPacket(msgPack, addr):
  global packetsSent, delayedCount
  with delayedCond:
    packetsSent = packetsSent + 1
    if NET_DELAY_MAX > 0:
      when = time.time() + random.random() * NET_DELAY_MAX
      delayedCount = delayedCount + 1
      heapq.heappush(delayed, (when, delayedCount, msgPack, addr))
      delayedCond.notify()
      return
  udpSocket.sendto(msgPack, addr)

# Thread que solta os pacotes atrasados quando chega a hora de cada um
class DelayedSender(threading.Thread):
  def run(self):
    while True:
      with delayedCond:
        while not delayed or delayed[0][0] > time.time():
          delayedCond.wait(delayed[0][0] - time.time() if delayed else None)
        (when, n, msgPack, addr) = heapq.heappop(delayed)
      udpSocket.sendto(msgPack, addr)

# Envia uma mensagem e guarda ate chegar o ACK do destino.
# seq identifica a mensagem no ACK: -1 para o READY, 0 em diante para os dados.
def sendReliable(msg, peer, seq):
  addr = (peer[0], peer[1])
  msgPack = json.dumps(msg).encode()
  with lock:
    pending[(addr, msg[1], seq)] = [msgPack, time.time()]
  sendPacket(msgPack, addr)

# As duas funcoes abaixo enviam para todos os peers da lista (inclusive para si)
def sendReady(r, myself, peers):
  for addrToSend in peers:
    print('Sending handshake to ', addrToSend)
    sendReliable(('READY', r, myself), addrToSend, -1)

def sendData(r, myself, content, peers):
  with lock:
    seq = outSeq[r]
    outSeq[r] = seq + 1
    for addrToSend in peers:
      sendReliable(('DATA', r, myself, seq, content), addrToSend, seq)

# Wait until handshakes are received from all other processes
# (to make sure that all processes are synchronized before they start exchanging messages)
def waitHandshakes(r):
  while len(readyFrom[r]) < N:
    time.sleep(0.01)

# Pacotes enviados, reenvios e pacotes descartados na rodada atual
def getStats():
  return (packetsSent, retransmissions, simulatedLosses)

# Thread que reenvia as mensagens sem confirmacao ha mais de RETRANSMIT_INTERVAL
class Retransmitter(threading.Thread):
  def run(self):
    global retransmissions
    while True:
      time.sleep(RETRANSMIT_INTERVAL / 5)
      now = time.time()
      with lock:
        for key in pending:
          if now - pending[key][1] > RETRANSMIT_INTERVAL:
            sendPacket(pending[key][0], key[0])
            pending[key][1] = now
            retransmissions = retransmissions + 1

# Entrega uma mensagem a camada de cima e passa a esperar a seguinte do remetente.
# Chamada com o lock ja adquirido.
def deliver(r, sender, seq, content):
  nextSeq[r][sender] = seq + 1
  deliverHandler(r, sender, content)

# Thread que recebe todas as mensagens UDP. Fica rodando enquanto o processo
# existir, para continuar confirmando reenvios mesmo depois do fim da rodada.
class MsgHandler(threading.Thread):
  def __init__(self, sock):
    threading.Thread.__init__(self)
    self.sock = sock

  def run(self):
    global simulatedLosses
    print('Handler is ready.')
    while True:
      (msgPack, addr) = self.sock.recvfrom(4096)   # receive data from client

      # Perda simulada: descarta o pacote como se ele tivesse se perdido na rede.
      # Vale para qualquer tipo, inclusive os ACKs.
      if random.random() < LOSS_RATE:
        simulatedLosses = simulatedLosses + 1
        continue

      # Um pacote que nao e JSON ou nao tem o formato esperado (de outro programa
      # mandando para esta porta, por exemplo) e descartado. Sem isso a excecao
      # matava esta thread e o peer parava de receber e de confirmar.
      try:
        msg = json.loads(msgPack)

        if msg[0] == 'ACK':
          # ('ACK', rodada, endereco de quem confirmou, seq)
          with lock:
            pending.pop((tuple(msg[2]), msg[1], msg[3]), None)
          continue

        r = msg[1]
        with lock:
          createRound(r)
          if msg[0] == 'READY':
            # ('READY', rodada, remetente)
            seq = -1
            if msg[2] not in readyFrom[r]:
              readyFrom[r].add(msg[2])
              print('--- Handshake received: ', msg[2])
          elif msg[0] == 'DATA':
            # ('DATA', rodada, remetente, seq, conteudo)
            sender = msg[2]
            seq = msg[3]
            content = msg[4]
            if sender not in nextSeq[r]:
              nextSeq[r][sender] = 0
              holdBack[r][sender] = {}
            if seq == nextSeq[r][sender]:
              # e a proxima esperada: entrega, e depois as seguintes que ja estavam guardadas
              deliver(r, sender, seq, content)
              while nextSeq[r][sender] in holdBack[r][sender]:
                s = nextSeq[r][sender]
                deliver(r, sender, s, holdBack[r][sender].pop(s))
            elif seq > nextSeq[r][sender]:
              # chegou antes de uma anterior (que se perdeu ou atrasou): guarda
              holdBack[r][sender][seq] = content
            # se seq < nextSeq, e uma duplicada: so confirma
          else:
            # tipo desconhecido: nao e deste protocolo, nao confirma
            continue

      except (ValueError, TypeError, IndexError, KeyError) as e:
        print('Discarded malformed packet from ' + str(addr) + ': ' + repr(e))
        continue

      # Confirma sempre, mesmo uma duplicada: o ACK anterior pode ter se perdido
      ack = ('ACK', r, myUdpAddr, seq)
      sendPacket(json.dumps(ack).encode(), addr)

# Abre o socket UDP e liga as threads. ip e porta sao os que o peer registra
# no group manager; handler e a funcao chamada a cada mensagem entregue.
def startMulticast(ip, udpPort, handler):
  global udpSocket, myUdpAddr, deliverHandler
  myUdpAddr = (ip, udpPort)
  deliverHandler = handler
  udpSocket = socket(AF_INET, SOCK_DGRAM)
  # Allow immediate reuse of the port after closing
  udpSocket.setsockopt(SOL_SOCKET, SO_REUSEADDR, 1)
  udpSocket.bind(('0.0.0.0', udpPort))
  # As threads sao daemon para o processo terminar quando a principal terminar
  for thread in (MsgHandler(udpSocket), Retransmitter(), DelayedSender()):
    thread.daemon = True
    thread.start()

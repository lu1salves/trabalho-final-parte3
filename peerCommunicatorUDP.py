from constMP import * #-
import multicast
import ordemtotal
import bancodados
import threading
import random
import time
import sys
import queue
from concurrent import futures
import grpc
import mpcomm_pb2
import mpcomm_pb2_grpc
from requests import get

# Uso: python3 peerCommunicatorUDP.py [ip porta_udp porta_tcp]
# Com os argumentos da pra rodar varios peers na mesma maquina.
# Sem argumentos usa o IP publico e as portas do constMP.py.
myAddr = None
if len(sys.argv) == 4:
  myAddr = sys.argv[1]
  PEER_UDP_PORT = int(sys.argv[2])
  PEER_TCP_PORT = int(sys.argv[3])

PEERS = []

# Numero da rodada. Cada sinal de inicio do comparison server comeca uma rodada nova.
# As mensagens levam o numero da rodada para que um reenvio atrasado
# de uma rodada nao seja contado na seguinte.
roundNumber = 0

# Estado da rodada atual
myself = None
applied = []     # (remetente, seq, ts) na ordem em que os comandos foram aplicados
sentAt = {}      # seq -> hora em que este peer enviou o comando
delays = []      # tempo entre enviar um comando proprio e aplica-lo
lastApplied = 0  # hora do ultimo comando aplicado

# Fila onde o servico gRPC coloca o sinal de inicio recebido do comparison server
startQueue = queue.Queue()

# Servico gRPC do peer: recebe o sinal de inicio do comparison server
# e responde as consultas de saldo
class Peer(mpcomm_pb2_grpc.PeerServicer):
  def Start(self, request, context):
    startQueue.put((request.peer_id, request.n_msgs, request.ordering))
    text = 'Peer process '+str(request.peer_id)+' started.'
    if request.ordering != ORDERING:
      text = text + ' WARNING: peer had ORDERING=' + ORDERING + ', using ' + request.ordering + ' from the server'
    return mpcomm_pb2.Reply(text=text)

  # Leitura local: responde com o saldo da replica deste peer, sem falar com
  # os outros peers. Por isso peers diferentes podem dar respostas diferentes.
  def Query(self, request, context):
    reply = mpcomm_pb2.QueryReply()
    if request.account == '':
      state = bancodados.getState()
      for account in state:
        reply.balances.add(account=account, value=state[account])
    else:
      value = bancodados.getBalance(request.account)
      if value != None:
        reply.balances.add(account=request.account, value=value)
    print('Query for account ' + repr(request.account) + ' answered: ' + str(len(reply.balances)) + ' balance(s)')
    return reply

peerServer = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
mpcomm_pb2_grpc.add_PeerServicer_to_server(Peer(), peerServer)
peerServer.add_insecure_port('0.0.0.0:' + str(PEER_TCP_PORT))
peerServer.start()


def get_public_ip():
  ipAddr = get('https://api.ipify.org').content.decode('utf8')
  print('My public IP address is: {}'.format(ipAddr))
  return ipAddr

# Function to register this peer with the group manager
def registerWithGroupManager(ipAddr):
  print ('Connecting to group manager: ', (GROUPMNGR_ADDR,GROUPMNGR_TCP_PORT))
  channel = grpc.insecure_channel(GROUPMNGR_ADDR + ':' + str(GROUPMNGR_TCP_PORT))
  stub = mpcomm_pb2_grpc.GroupManagerStub(channel)
  req = mpcomm_pb2.PeerInfo(ipaddr=ipAddr, udp_port=PEER_UDP_PORT, rpc_port=PEER_TCP_PORT)
  print ('Registering with group manager: ', (ipAddr, PEER_UDP_PORT, PEER_TCP_PORT))
  stub.Register(req)
  channel.close()

def getListOfPeers():
  print ('Connecting to group manager: ', (GROUPMNGR_ADDR,GROUPMNGR_TCP_PORT))
  channel = grpc.insecure_channel(GROUPMNGR_ADDR + ':' + str(GROUPMNGR_TCP_PORT))
  stub = mpcomm_pb2_grpc.GroupManagerStub(channel)
  print ('Getting list of peers from group manager')
  reply = stub.List(mpcomm_pb2.Empty())
  # cada peer da lista: (ip, porta UDP, porta TCP)
  PEERS = []
  for p in reply.peers:
    PEERS.append((p.ipaddr, p.udp_port, p.rpc_port))
  print ('Got list of peers: ', PEERS)
  channel.close()
  return PEERS

# Function to wait for start signal from comparison server:
def waitToStart():
  # fica bloqueado ate o servico gRPC receber uma chamada Start
  (myself, nMsgs, ordering) = startQueue.get()
  return (myself, nMsgs, ordering)

# Monta o relatorio da replica (operacoes aplicadas, saldos finais e medidas) e manda
# ao servidor de comparacao por RPC. Devolve as operacoes: (ts, remetente, seq, comando, resultado)
def sendReportToServer(roundSeconds):
  print('Sending the report of my replica to the server for comparison...')
  channel = grpc.insecure_channel(SERVER_ADDR + ':' + str(SERVER_PORT))
  stub = mpcomm_pb2_grpc.ComparisonServerStub(channel)
  (packets, retransmissions, simulatedLosses) = multicast.getStats()
  report = mpcomm_pb2.ReplicaReport(peer_id=myself, round_seconds=roundSeconds,
      delay_ms=1000 * sum(delays) / len(delays), packets=packets, retransmissions=retransmissions)
  ops = []
  for i in range(len(applied)):
    (sender, seq, ts) = applied[i]
    (cmd, result) = bancodados.opLog[i]
    ops.append((ts, sender, seq, cmd, result))
    op = report.ops.add(sender=sender, seq=seq, result=result, ts=ts)
    fillCommand(op.cmd, cmd)
  state = bancodados.getState()
  for account in state:
    report.state.add(account=account, value=state[account])
  stub.SendReport(report)
  channel.close()
  return ops

# Passa o comando (tupla do bancodados.py) para a mensagem Command do contrato
def fillCommand(protoCmd, cmd):
  protoCmd.op = cmd[0]
  protoCmd.account = cmd[1]
  if cmd[0] == 'TRANSFER':
    protoCmd.target = cmd[2]
    protoCmd.value = cmd[3]
  else:
    protoCmd.value = cmd[2]

# Chamada pelo ordemtotal.py a cada comando entregue: aplica na replica local
def onDeliver(sender, seq, cmd, ts):
  global lastApplied
  applied.append((sender, seq, ts))
  bancodados.applyCommand(cmd)
  lastApplied = time.time()
  if sender == myself:
    delays.append(lastApplied - sentAt[seq])

# From here, code is executed when program starts:
if myAddr == None:
  ipAddr = get_public_ip()
else:
  ipAddr = myAddr
print('ORDERING: ' + ORDERING)
ordemtotal.init(onDeliver)
multicast.startMulticast(ipAddr, PEER_UDP_PORT, ordemtotal.onMessage)
registerWithGroupManager(ipAddr)

while 1:
  print('Waiting for signal to start...')
  (myself, nMsgs, ordering) = waitToStart()
  print('I am up, and my ID is: ', str(myself))

  if nMsgs == 0:
    print('Terminating.')
    # espera 1 segundo para a resposta do Start sair antes de fechar
    peerServer.stop(1)
    exit(0)

  roundNumber = roundNumber + 1
  applied = []
  sentAt = {}
  delays = []
  multicast.startRound(roundNumber)
  # A replica volta ao saldo inicial antes do READY: ninguem manda dados antes
  # de receber o READY de todos, entao nenhum comando chega na replica antes do reset
  bancodados.resetDatabase()

  PEERS = getListOfPeers()
  # A ordem vem do servidor: se um peer tem ORDERING diferente dos outros, ele
  # espera CLOCK de quem nao manda (ou nao manda os que esperam dele) e a rodada trava
  if ordering != ORDERING:
    print('WARNING: my ORDERING is ' + ORDERING + ', but the server uses ' + ordering + '. Using ' + ordering + '.')
  ordemtotal.startRound(roundNumber, myself, PEERS, ordering)

  # Send handshakes. Cada READY e reenviado ate o destino confirmar.
  multicast.sendReady(roundNumber, myself, PEERS)

  multicast.waitHandshakes(roundNumber)
  print('Main Thread: Received all handshakes.')
  start = time.time()

  # Send a sequence of data messages to all other processes
  for msgNumber in range(0, nMsgs):
    # Wait some random time between successive messages
    time.sleep(random.randrange(10,100)/1000)
    cmd = bancodados.randomCommand()
    sentAt[msgNumber] = time.time()
    ordemtotal.broadcast(msgNumber, cmd)
    print('Sent message ' + str(msgNumber) + ': ' + str(cmd))

  ordemtotal.waitRoundEnd(nMsgs)
  (packets, retransmissions, simulatedLosses) = multicast.getStats()
  print('Applied all commands. Packets sent: ' + str(packets) + ', retransmissions: ' + str(retransmissions) + ', simulated losses: ' + str(simulatedLosses))
  print('Final state of my replica: ' + str(bancodados.getState()))

  ops = sendReportToServer(lastApplied - start)

  # Write log file
  logFile = open('logfile'+str(myself)+'.log', 'w')
  logFile.writelines(str(ops))
  logFile.close()

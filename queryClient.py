from constMP import *
import sys
import grpc
import mpcomm_pb2
import mpcomm_pb2_grpc

# Cliente de consulta de saldo. Pega a lista de peers no group manager e pergunta
# o saldo a cada um. Cada peer responde lendo so a sua replica (leitura local),
# entao, se as replicas divergiram, as respostas saem diferentes.
#
# Uso: python3 queryClient.py [conta]
# Sem a conta, pede o saldo de todas as contas.
# Precisa do group manager e dos peers no ar (antes de encerrar com 0 no comparisonServer).

account = ''
if len(sys.argv) == 2:
  account = sys.argv[1]

def getListOfPeers():
  channel = grpc.insecure_channel(GROUPMNGR_ADDR + ':' + str(GROUPMNGR_TCP_PORT))
  stub = mpcomm_pb2_grpc.GroupManagerStub(channel)
  reply = stub.List(mpcomm_pb2.Empty())
  channel.close()
  # cada peer da lista: (ip, porta UDP, porta TCP)
  peers = []
  for p in reply.peers:
    peers.append((p.ipaddr, p.udp_port, p.rpc_port))
  return peers

# Pergunta o saldo a um peer e devolve um dicionario conta -> saldo
def queryPeer(peer, account):
  channel = grpc.insecure_channel(peer[0] + ':' + str(peer[2]))
  stub = mpcomm_pb2_grpc.PeerStub(channel)
  reply = stub.Query(mpcomm_pb2.QueryRequest(account=account))
  channel.close()
  balances = {}
  for b in reply.balances:
    balances[b.account] = b.value
  return balances

peers = getListOfPeers()
print('Querying ' + str(len(peers)) + ' peers for account ' + (account if account != '' else '(all)'))

# O comparisonServer da a cada peer o numero da sua posicao na lista, entao
# o i-esimo da lista e o peer i
answers = []
for i in range(len(peers)):
  balances = queryPeer(peers[i], account)
  answers.append(balances)
  if balances == {}:
    print('Peer ' + str(i) + ' (' + peers[i][0] + ':' + str(peers[i][2]) + ') => account not found')
  else:
    print('Peer ' + str(i) + ' (' + peers[i][0] + ':' + str(peers[i][2]) + ') => ' + str(balances))

# Compara as respostas: todas iguais ou nao
same = True
for balances in answers:
  if balances != answers[0]:
    same = False
if same:
  print('All peers gave the same answer.')
else:
  print('Peers gave DIFFERENT answers (the replicas diverged).')

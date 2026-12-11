from constMP import *
import time
import sys
import threading
from concurrent import futures
import grpc
import mpcomm_pb2
import mpcomm_pb2_grpc

# Relatorios recebidos dos peers na rodada atual: peer_id -> (operacoes, estado final).
# Cada operacao e (remetente, seq, comando, resultado), na ordem em que o peer aplicou.
# timestamps e stats guardam os timestamps de Lamport e as medidas de cada peer.
# O estado final e um dicionario conta -> saldo.
reports = {}
timestamps = {}
stats = {}
lock = threading.Lock()

# Servico gRPC que recebe o relatorio de cada peer (operacoes aplicadas e saldos finais)
class ComparisonServer(mpcomm_pb2_grpc.ComparisonServerServicer):
	def SendReport(self, request, context):
		ops = []
		for op in request.ops:
			ops.append((op.sender, op.seq, protoToCommand(op.cmd), op.result))
		state = {}
		for b in request.state:
			state[b.account] = b.value
		# o print fica dentro do lock: cada relatorio chega numa thread do gRPC,
		# e prints de threads diferentes ao mesmo tempo saem misturados na mesma linha
		with lock:
			reports[request.peer_id] = (ops, state)
			timestamps[request.peer_id] = [(op.ts, op.sender) for op in request.ops]
			stats[request.peer_id] = (request.round_seconds, request.delay_ms, request.packets, request.retransmissions)
			print ('Received report from peer ' + str(request.peer_id))
		return mpcomm_pb2.Reply(text='report received')

# Passa a mensagem Command do contrato para a tupla do bancodados.py
def protoToCommand(c):
	if c.op == 'TRANSFER':
		return (c.op, c.account, c.target, c.value)
	return (c.op, c.account, c.value)

server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
mpcomm_pb2_grpc.add_ComparisonServerServicer_to_server(ComparisonServer(), server)
server.add_insecure_port('0.0.0.0:' + str(SERVER_PORT))
server.start()
print('ORDERING: ' + ORDERING)

def mainLoop():
	cont = 1
	while 1:
		nMsgs = promptUser()
		channel = grpc.insecure_channel(GROUPMNGR_ADDR + ':' + str(GROUPMNGR_TCP_PORT))
		stub = mpcomm_pb2_grpc.GroupManagerStub(channel)
		reply = stub.List(mpcomm_pb2.Empty())
		peerList = []
		for p in reply.peers:
			peerList.append((p.ipaddr, p.udp_port, p.rpc_port))
		print("List of Peers: ", peerList)
		startPeers(peerList,nMsgs)
		if nMsgs != 0:
			print('Now, wait for the message logs from the communicating peers...')
			waitForLogsAndCompare(nMsgs)
		else:
			print('Stopping.')
			server.stop(1)

			# Tell group manager to stop
			stub.Stop(mpcomm_pb2.Empty())
			channel.close()
			break

def promptUser():
	nMsgs = int(input('Enter the number of messages for each peer to send (0 to terminate)=> '))
	return nMsgs

def startPeers(peerList,nMsgs):
	# Connect to each of the peers and send the 'initiate' signal:
	peerNumber = 0
	for peer in peerList:
		# peer = (ip, porta UDP, porta do servico gRPC)
		channel = grpc.insecure_channel(peer[0] + ':' + str(peer[2]))
		stub = mpcomm_pb2_grpc.PeerStub(channel)
		# manda junto o ORDERING do servidor: todos os peers usam a mesma ordem na rodada
		reply = stub.Start(mpcomm_pb2.StartRequest(peer_id=peerNumber, n_msgs=nMsgs, ordering=ORDERING))
		print(reply.text)
		channel.close()
		peerNumber = peerNumber + 1

def waitForLogsAndCompare(N_MSGS):
	# Wait until the gRPC service has received the reports from all the peer processes
	while len(reports) < N:
		time.sleep(0.1)

	# msgs[i] = log do peer i: (remetente, seq) na ordem em que o peer aplicou
	msgs = []
	for i in range(0,N):
		log = []
		for op in reports[i][0]:
			log.append((op[0], op[1]))
		msgs.append(log)

	unordered = 0

	# Cada peer recebe N_MSGS mensagens de cada um dos N peers (inclusive dele mesmo).
	# Se alguma mensagem se perdeu, os logs podem ter tamanhos diferentes,
	# entao a comparacao por posicao vai ate o menor log.
	shortest = len(msgs[0])
	for i in range(1,N):
		if len(msgs[i]) < shortest:
			shortest = len(msgs[i])

	# Compare the lists of messages (todas as posicoes e todos os peers)
	for j in range(0,shortest):
		firstMsg = msgs[0][j]
		for i in range(1,N):
			if firstMsg != msgs[i][j]:
				unordered = unordered + 1
				break

	print ('Found ' + str(unordered) + ' unordered message rounds')

	# Verifica cada log separado: mensagens que faltaram e ordem FIFO por remetente
	totalMissing = 0
	totalFifoErrors = 0
	for i in range(0,N):
		lastSeq = {}    # ultimo numero de sequencia recebido de cada remetente
		received = {}   # numeros de sequencia recebidos de cada remetente
		fifoErrors = 0
		for (sender, seq) in msgs[i]:
			if sender in lastSeq and seq < lastSeq[sender]:
				fifoErrors = fifoErrors + 1
			lastSeq[sender] = seq
			if sender not in received:
				received[sender] = set()
			received[sender].add(seq)
		missing = 0
		for sender in range(0,N):
			if sender in received:
				missing = missing + N_MSGS - len(received[sender])
			else:
				missing = missing + N_MSGS
		print ('Log ' + str(i) + ': ' + str(len(msgs[i])) + ' messages, ' + str(missing) + ' missing, ' + str(fifoErrors) + ' FIFO violations')
		totalMissing = totalMissing + missing
		totalFifoErrors = totalFifoErrors + fifoErrors

	print ('Total: ' + str(totalMissing) + ' missing messages and ' + str(totalFifoErrors) + ' FIFO violations')

	compareOperations()
	compareStates()
	showMeasures(N_MSGS)

	# limpa os relatorios para a proxima rodada
	with lock:
		reports.clear()

# Compara o resultado de cada comando nas replicas. Como os comandos nao comutam,
# o mesmo comando pode ser aceito em uma replica e recusado em outra.
def compareOperations():
	commands = {}   # (remetente, seq) -> comando
	results = {}    # (remetente, seq) -> {peer: resultado}
	for i in range(0,N):
		for (sender, seq, cmd, result) in reports[i][0]:
			commands[(sender, seq)] = cmd
			if (sender, seq) not in results:
				results[(sender, seq)] = {}
			results[(sender, seq)][i] = result

	different = 0
	example = None
	for key in sorted(results):
		if len(set(results[key].values())) > 1:
			different = different + 1
			if example == None:
				example = key
	print ('Operations with different results between replicas: ' + str(different) + ' of ' + str(len(results)))
	if example != None:
		print ('Example: ' + str(commands[example]) + ' from process ' + str(example[0]) + ' (message ' + str(example[1]) + ')')
		for i in sorted(results[example]):
			print ('  peer ' + str(i) + ': ' + results[example][i])

# Compara o estado final (saldo de cada conta) de todas as replicas
def compareStates():
	print ('Final state of each replica:')
	for i in range(0,N):
		print ('  peer ' + str(i) + ': ' + str(reports[i][1]))
	diverged = 0
	for account in sorted(INITIAL_ACCOUNTS):
		balances = []
		for i in range(0,N):
			balances.append(reports[i][1].get(account))
		if len(set(balances)) == 1:
			print ('Account ' + account + ': same balance on all replicas (' + str(balances[0]) + ')')
		else:
			diverged = diverged + 1
			print ('Account ' + account + ': DIVERGED, balances by peer ' + str(balances))
	if diverged == 0:
		print ('Replicas are consistent: all accounts have the same balance everywhere')
	else:
		print ('Replicas DIVERGED: ' + str(diverged) + ' of ' + str(len(INITIAL_ACCOUNTS)) + ' accounts differ between replicas')


# Confere a ordem total pelos timestamps e mostra o custo da rodada
def showMeasures(nMsgs):
	if ORDERING == 'total':
		# a ordem de entrega tem que ser crescente em (timestamp, remetente)
		wrong = 0
		for i in range(0,N):
			for j in range(1,len(timestamps[i])):
				if timestamps[i][j] <= timestamps[i][j-1]:
					wrong = wrong + 1
		print ('Deliveries out of (timestamp, sender) order: ' + str(wrong))
	seconds = max(stats[i][0] for i in range(0,N))
	delay = sum(stats[i][1] for i in range(0,N)) / N
	packets = sum(stats[i][2] for i in range(0,N))
	retransmissions = sum(stats[i][3] for i in range(0,N))
	print ('Measures: ordering=%s round_seconds=%.2f delay_ms=%.1f packets=%d packets_per_command=%.1f retransmissions=%d'
		% (ORDERING, seconds, delay, packets, packets / (N * nMsgs), retransmissions))


# Initiate server:
mainLoop()

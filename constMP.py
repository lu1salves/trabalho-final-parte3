import os

# Os valores abaixo marcados com os.environ podem ser trocados por variavel de
# ambiente, sem editar o arquivo (o experimentos.py usa isso).

PEER_UDP_PORT = 6789
PEER_TCP_PORT = 5679
N = int(os.environ.get('N', 6))   # Number of peers

# Ordem de entrega dos comandos:
#   'total' - ordem total com relogios de Lamport (ordemtotal.py)
#   'fifo'  - so a ordem por remetente, como na Parte 2
ORDERING = os.environ.get('ORDERING', 'total')
# Na AWS o IP publico muda a cada sessao: basta um export em cada terminal
SERVER_ADDR = os.environ.get('SERVER_ADDR', '127.0.0.1')
SERVER_PORT = 5678
GROUPMNGR_ADDR = os.environ.get('GROUPMNGR_ADDR', '127.0.0.1')
GROUPMNGR_TCP_PORT = 5680


# Tempo (em segundos) sem confirmacao antes de reenviar uma mensagem
RETRANSMIT_INTERVAL = 0.5

# Fracao dos pacotes UDP recebidos que o peer descarta de proposito, para simular
# perda na rede (0.2 = 20%). Em 0 nao ha perda simulada.
LOSS_RATE = float(os.environ.get('LOSS_RATE', 0.0))

# Atraso maximo (em segundos) que cada pacote UDP espera antes de ser enviado. O atraso
# de cada pacote e sorteado entre 0 e esse valor, para simular a latencia variavel da
# rede. Em 0 os pacotes saem na hora.
NET_DELAY_MAX = float(os.environ.get('NET_DELAY_MAX', 0.0))

# Base de dados replicada (bancodados.py): contas e saldo inicial de cada uma, em reais
# inteiros. Toda replica comeca cada rodada com estes saldos.
INITIAL_ACCOUNTS = {'A': 1000, 'B': 1000, 'C': 1000}

# Comandos que os peers geram ao acaso: valor maximo de deposito, saque e transferencia
# e percentual maximo de rendimento
MAX_VALUE = 500
MAX_PERCENT = 10

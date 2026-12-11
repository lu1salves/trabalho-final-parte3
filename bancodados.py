from constMP import *
import random
import threading

# Base de dados de contas bancarias que cada peer mantem como replica.
# Nao conhece rede nem multicast: so recebe comandos e muda (ou le) os saldos.
#
# Comandos (tuplas):
#   ('DEPOSIT', conta, valor)           soma valor ao saldo
#   ('WITHDRAW', conta, valor)          tira valor, so se o saldo cobrir
#   ('INTEREST', conta, percentual)     rendimento: saldo + saldo * percentual / 100
#   ('TRANSFER', origem, destino, valor) tira da origem (se o saldo cobrir) e soma no destino
#
# Os comandos nao comutam: o resultado depende da ordem em que sao aplicados.
# Exemplo com saldo 1000: DEPOSIT 100 e depois INTEREST 10 da 1210,
# INTEREST 10 e depois DEPOSIT 100 da 1200.

# A thread do multicast aplica comandos enquanto as threads do gRPC consultam: o lock
# impede uma consulta de ver uma transferencia pela metade
lock = threading.RLock()

accounts = {}   # conta -> saldo desta replica
opLog = []      # comandos na ordem em que foram aplicados: (comando, resultado)

# Volta a replica para o saldo inicial (no comeco de cada rodada)
def resetDatabase():
  with lock:
    accounts.clear()
    for name in INITIAL_ACCOUNTS:
      accounts[name] = INITIAL_ACCOUNTS[name]
    del opLog[:]

# Aplica um comando na replica e devolve o resultado: 'ok' ou o motivo da recusa.
# Um comando recusado nao muda nenhum saldo, mas fica no log do mesmo jeito.
def applyCommand(cmd):
  with lock:
    return execute(cmd)

def execute(cmd):
  op = cmd[0]
  if op == 'DEPOSIT':
    result = deposit(cmd[1], cmd[2])
  elif op == 'WITHDRAW':
    result = withdraw(cmd[1], cmd[2])
  elif op == 'INTEREST':
    result = interest(cmd[1], cmd[2])
  elif op == 'TRANSFER':
    result = transfer(cmd[1], cmd[2], cmd[3])
  else:
    result = 'comando desconhecido'
  opLog.append((cmd, result))
  print('Applied ' + str(cmd) + ': ' + result)
  return result

def deposit(account, value):
  if account not in accounts:
    return 'conta inexistente'
  accounts[account] = accounts[account] + value
  return 'ok'

def withdraw(account, value):
  if account not in accounts:
    return 'conta inexistente'
  if accounts[account] < value:
    return 'saldo insuficiente'
  accounts[account] = accounts[account] - value
  return 'ok'

def interest(account, percent):
  if account not in accounts:
    return 'conta inexistente'
  # divisao inteira, para todas as replicas chegarem ao mesmo numero
  accounts[account] = accounts[account] + accounts[account] * percent // 100
  return 'ok'

def transfer(source, target, value):
  if source not in accounts or target not in accounts or source == target:
    return 'conta invalida'
  if accounts[source] < value:
    return 'saldo insuficiente'
  accounts[source] = accounts[source] - value
  accounts[target] = accounts[target] + value
  return 'ok'

# Consulta: le o saldo local, sem mexer na base
def getBalance(account):
  with lock:
    return accounts.get(account)

# Copia do estado atual (conta -> saldo)
def getState():
  with lock:
    return dict(accounts)

# Gera um comando ao acaso, para os peers terem o que enviar
def randomCommand():
  op = random.choice(['DEPOSIT', 'WITHDRAW', 'INTEREST', 'TRANSFER'])
  account = random.choice(list(INITIAL_ACCOUNTS))
  if op == 'INTEREST':
    return (op, account, random.randint(1, MAX_PERCENT))
  if op == 'TRANSFER':
    others = []
    for name in INITIAL_ACCOUNTS:
      if name != account:
        others.append(name)
    return (op, account, random.choice(others), random.randint(1, MAX_VALUE))
  return (op, account, random.randint(1, MAX_VALUE))

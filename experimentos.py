# Roda o sistema inteiro na maquina local em varios cenarios, com ordem FIFO e com
# ordem total, e resume os resultados.
# Uso: python3 experimentos.py [-r repeticoes] [-m comandos_por_peer]
# Grava resultados.csv e a saida do comparisonServer de cada execucao em resultados/.
import argparse
import csv
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'resultados')

# nome, atraso maximo (s), perda
SCENARIOS = [
  ('sem atraso',          0.0, 0.0),
  ('atraso',              0.2, 0.0),
  ('atraso e perda',      0.2, 0.2),
]

def start(args, env, **kwargs):
  return subprocess.Popen([sys.executable, '-u'] + args, cwd=HERE, env=env, **kwargs)

def run(ordering, delay, loss, rounds, nMsgs, outFile):
  env = dict(os.environ, ORDERING=ordering, NET_DELAY_MAX=str(delay), LOSS_RATE=str(loss), N='6')
  quiet = {'stdout': subprocess.DEVNULL}
  processes = []
  try:
    processes.append(start(['GroupMngr.py'], env, **quiet))
    time.sleep(1)
    for i in range(6):
      processes.append(start(['peerCommunicatorUDP.py', '127.0.0.1', str(6789 + i), str(5681 + i)], env, **quiet))
    time.sleep(2)
    server = start(['comparisonServer.py'], env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    processes.append(server)
    output = server.communicate((str(nMsgs) + '\n') * rounds + '0\n', timeout=600)[0]
    for p in processes:
      p.wait(timeout=30)
  finally:
    for p in processes:
      if p.poll() is None:
        p.kill()
  with open(outFile, 'w') as f:
    f.write(output)
  return output

def parse(output):
  unordered = [int(x) for x in re.findall(r'Found (\d+) unordered', output)]
  missing = [int(x) for x in re.findall(r'Total: (\d+) missing', output)]
  fifo = [int(x) for x in re.findall(r'and (\d+) FIFO violations', output)]
  different = [int(x) for x in re.findall(r'between replicas: (\d+) of', output)]
  diverged = ['Replicas DIVERGED' in block for block in re.findall(r'Replicas (?:are consistent|DIVERGED)[^\n]*', output)]
  measures = re.findall(r'round_seconds=(\S+) delay_ms=(\S+) packets=(\d+) packets_per_command=(\S+) retransmissions=(\d+)', output)
  rows = []
  for i in range(len(measures)):
    m = measures[i]
    rows.append({'unordered': unordered[i], 'missing': missing[i], 'fifo_violations': fifo[i],
      'different_results': different[i], 'diverged': int(diverged[i]), 'round_seconds': float(m[0]),
      'delay_ms': float(m[1]), 'packets_per_command': float(m[3]), 'retransmissions': int(m[4])})
  return rows

def main():
  parser = argparse.ArgumentParser()
  parser.add_argument('-r', type=int, default=10, help='rodadas por cenario')
  parser.add_argument('-m', type=int, default=20, help='comandos por peer em cada rodada')
  args = parser.parse_args()
  os.makedirs(OUT, exist_ok=True)

  allRows = []
  summary = []
  for (name, delay, loss) in SCENARIOS:
    for ordering in ('fifo', 'total'):
      print('Running: ' + name + ', ' + ordering, flush=True)
      outFile = os.path.join(OUT, name.replace(' ', '_') + '_' + ordering + '.txt')
      rows = parse(run(ordering, delay, loss, args.r, args.m, outFile))
      if len(rows) != args.r:
        sys.exit('Expected ' + str(args.r) + ' rounds, got ' + str(len(rows)) + '. See ' + outFile)
      for i in range(len(rows)):
        allRows.append(dict(scenario=name, delay_max=delay, loss=loss, ordering=ordering, round=i + 1, **rows[i]))
      mean = lambda key: sum(row[key] for row in rows) / len(rows)
      summary.append('| %s | %s | %d/%d | %.1f | %.1f | %.0f | %.1f | %.2f |' % (name, ordering,
        sum(row['diverged'] for row in rows), len(rows), mean('unordered'), mean('different_results'),
        mean('delay_ms'), mean('packets_per_command'), mean('round_seconds')))

  with open(os.path.join(HERE, 'resultados.csv'), 'w', newline='') as f:
    writer = csv.DictWriter(f, fieldnames=list(allRows[0]), lineterminator='\n')
    writer.writeheader()
    writer.writerows(allRows)

  print('\n| Cenario | Ordem | Rodadas divergentes | Posicoes fora de ordem | Resultados diferentes | Atraso ate aplicar (ms) | Pacotes por comando | Duracao da rodada (s) |')
  print('|---|---|---|---|---|---|---|---|')
  print('\n'.join(summary))

main()

#!/bin/bash
# Teste de carga na maquina local: 6 peers, ordem total, atraso e perda simulados,
# uma rodada com 500 comandos por peer. Durante a rodada consulta a conta A a cada
# 2 s; depois da rodada consulta mais uma vez e encerra tudo.
# Uso (com o venv ativado): ./teste_carga.sh
# Grava em resultados/: carga_servidor.txt, carga_consulta_durante.txt e carga_consulta_depois.txt

cd "$(dirname "$0")"
export N=6 ORDERING=total NET_DELAY_MAX=0.2 LOSS_RATE=0.2
OUT=resultados
mkdir -p $OUT
rm -f $OUT/carga_servidor.txt $OUT/carga_consulta_durante.txt $OUT/carga_consulta_depois.txt

python -u GroupMngr.py > /dev/null &
sleep 1
for i in 0 1 2 3 4 5; do
  python -u peerCommunicatorUDP.py 127.0.0.1 $((6789 + i)) $((5681 + i)) > /dev/null &
done
sleep 2

# O servidor recebe 500 e, so depois que a rodada termina e a consulta final roda, 0
{
  echo 500
  while [ ! -f $OUT/carga_consulta_depois.txt ]; do sleep 1; done
  echo 0
} | python -u comparisonServer.py | tee $OUT/carga_servidor.txt &

# A rodada termina quando o servidor mostra as medidas
while ! grep -q '^Measures:' $OUT/carga_servidor.txt 2> /dev/null; do
  if grep -q 'Now, wait' $OUT/carga_servidor.txt 2> /dev/null; then
    echo "# $(date +%T)" >> $OUT/carga_consulta_durante.txt
    python -u queryClient.py A >> $OUT/carga_consulta_durante.txt
  fi
  sleep 2
done

echo "# $(date +%T)" > $OUT/carga_consulta_depois.txt.tmp
python -u queryClient.py A >> $OUT/carga_consulta_depois.txt.tmp
mv $OUT/carga_consulta_depois.txt.tmp $OUT/carga_consulta_depois.txt
wait

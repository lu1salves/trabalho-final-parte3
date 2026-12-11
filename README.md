# MPComm - Base de contas replicada com multicast totalmente ordenado

Parte 3. Na Parte 2 cada peer guardava uma réplica de uma base de contas e aplicava os comandos recebidos por multicast. Como o multicast só garantia a ordem FIFO por remetente, as réplicas terminavam com saldos diferentes. Nesta versão os peers se coordenam por **multicast totalmente ordenado com relógios lógicos de Lamport** (van Steen e Tanenbaum, *Distributed Systems*, Cap. 5), e todas as réplicas aplicam os mesmos comandos na mesma ordem.

## O problema

Os comandos não comutam. Com saldo 1000, um depósito de 100 seguido de um rendimento de 10% dá 1210; na ordem inversa dá 1200. Se a réplica 1 recebe o depósito primeiro e a réplica 2 recebe o rendimento primeiro, as duas ficam diferentes para sempre.

## Arquitetura

```mermaid
flowchart LR
  S[comparisonServer.py] -- "Start (gRPC)" --> P[peers]
  P -- "SendReport (gRPC)" --> S
  P -- "Register / List (gRPC)" --> G[GroupMngr.py]
  S -- "List / Stop (gRPC)" --> G
  Q[queryClient.py] -- "List (gRPC)" --> G
  Q -- "Query (gRPC)" --> P
  P <-- "multicast UDP: READY, CMD, CLOCK, ACK" --> P
```

Dentro de cada peer há camadas separadas:

```mermaid
flowchart TB
  A["peerCommunicatorUDP.py: rodada e serviços gRPC"]
  B["ordemtotal.py: relógio de Lamport e fila ordenada"]
  C["multicast.py: UDP confiável e FIFO por remetente"]
  D["bancodados.py: contas e comandos"]
  A -- "broadcast(comando)" --> B
  B -- "sendData" --> C
  C -- "onMessage (ordem FIFO)" --> B
  B -- "onDeliver (ordem total)" --> A
  A -- "applyCommand" --> D
```

## O algoritmo

1. Antes de enviar um comando, o peer incrementa o seu relógio `C` e envia `('CMD', C, seq, comando)` a todos, inclusive a si mesmo.
2. Ao receber uma mensagem com timestamp `T`, faz `C = max(C, T) + 1`.
3. Um `CMD` recebido entra numa fila ordenada por `(timestamp, id do remetente)`. O id desempata timestamps iguais.
4. Quem recebe o `CMD` de outro peer envia a todos `('CLOCK', C)`, que informa o seu relógio já adiantado.
5. O primeiro da fila, com timestamp `T`, só é aplicado quando já chegou de **todos** os peers alguma mensagem com timestamp maior ou igual a `T`.

O `CLOCK` é a confirmação do algoritmo de Lamport. Não confundir com o `ACK` do `multicast.py`, que só confirma a chegada de um pacote UDP para parar o reenvio.

Exemplo com dois peers que enviam ao mesmo tempo:

```mermaid
sequenceDiagram
  participant P0
  participant P1
  P0->>P1: CMD ts=1, depósito
  P1->>P0: CMD ts=1, rendimento
  Note over P0,P1: filas iguais: (1,P0) antes de (1,P1)
  P1->>P0: CLOCK ts=3
  P0->>P1: CLOCK ts=3
  Note over P0,P1: os dois aplicam depósito e depois rendimento
```

### Por que isso garante a mesma ordem

A garantia depende de três propriedades:

- **Entrega confiável:** toda mensagem é reenviada até ser confirmada, e duplicadas são descartadas.
- **FIFO por remetente:** `CMD` e `CLOCK` saem no mesmo fluxo numerado. O timestamp é escolhido e a mensagem numerada sob o mesmo lock, então no fluxo de um peer os timestamps só crescem.
- **Chave de ordenação única:** `(timestamp, remetente)` é igual para todos.

Quando um peer aplica o primeiro da fila, com timestamp `T`, já recebeu de cada peer `k` uma mensagem com timestamp `>= T`. Por FIFO e pelo crescimento dos timestamps, tudo o que `k` ainda vai entregar tem timestamp maior que `T`. Nenhum comando futuro pode passar na frente, logo todos aplicam a mesma sequência. Como `applyCommand` é determinístico (inclusive a divisão inteira do rendimento) e todos partem do mesmo saldo, os estados finais são iguais. Isso é replicação por máquina de estados.

Se o `CLOCK` fosse enviado fora do fluxo FIFO, ele poderia chegar antes de um `CMD` mais antigo do mesmo peer, e a regra 5 liberaria um comando cedo demais.

## Mudanças em relação à Parte 2

| Arquivo | Mudança |
|---|---|
| `ordemtotal.py` | Novo: relógio, fila e regra de entrega. |
| `multicast.py` | Passou a ter um único fluxo numerado por peer (o `END` saiu: a rodada acaba quando os `N*nMsgs` comandos são aplicados). Serialização com JSON no lugar de `pickle`, que permitia executar código com um pacote forjado. Atraso simulado com uma única thread. |
| `bancodados.py` | Lock nas operações, para a consulta não ver uma transferência pela metade. |
| `mpcomm.proto` | Valores em `int64` (com rendimentos compostos, rodadas grandes podiam estourar `int32`), timestamp em cada operação e medidas no relatório. |
| `comparisonServer.py` | Confere se a entrega seguiu `(timestamp, remetente)` e mostra as medidas da rodada. |
| `constMP.py` | `ORDERING` (`total` ou `fifo`). `N`, `ORDERING`, `LOSS_RATE`, `NET_DELAY_MAX`, `SERVER_ADDR` e `GROUPMNGR_ADDR` podem vir de variáveis de ambiente. O servidor manda o seu `ORDERING` no `Start`, e um peer com valor diferente avisa e usa o do servidor. |
| `experimentos.py` | Novo: roda os cenários e gera as tabelas. |

## Como rodar

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Se o `mpcomm.proto` mudar: `python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. mpcomm.proto`.

Na máquina local, cada comando em um terminal:

```bash
python GroupMngr.py
python peerCommunicatorUDP.py 127.0.0.1 6789 5681
python peerCommunicatorUDP.py 127.0.0.1 6790 5682
python peerCommunicatorUDP.py 127.0.0.1 6791 5683
python peerCommunicatorUDP.py 127.0.0.1 6792 5684
python peerCommunicatorUDP.py 127.0.0.1 6793 5685
python peerCommunicatorUDP.py 127.0.0.1 6794 5686
python comparisonServer.py
```

O servidor pede o número de comandos por peer; `0` encerra tudo. Entre uma rodada e outra, `python queryClient.py [conta]` consulta os saldos em todas as réplicas.

Para simular a rede, defina as variáveis nos terminais dos peers e do servidor, por exemplo `NET_DELAY_MAX=0.2 LOSS_RATE=0.2`. Com `ORDERING=fifo` o sistema volta ao comportamento da Parte 2.

Em várias máquinas: defina `SERVER_ADDR` e `GROUPMNGR_ADDR` (e `N`, se não forem 6 peers) por variável de ambiente em todos os terminais, libere as portas TCP 5678 a 5680 e a UDP 6789 só para os IPs do grupo e rode `python peerCommunicatorUDP.py` sem argumentos em cada máquina de peer. O exemplo completo está em [Execução na AWS](#execução-na-aws).

## Experimentos

```bash
python experimentos.py -r 10 -m 20
```

Seis peers na mesma máquina, 10 rodadas por cenário, 20 comandos por peer (120 por rodada). "Atraso" é um valor sorteado de 0 a 0,2 s por pacote; "perda" descarta 20% dos pacotes recebidos. Os valores são médias por rodada. Os dados de cada rodada estão em [`resultados.csv`](resultados.csv) e a saída completa do servidor em [`resultados/`](resultados/).

| Cenário | Ordem | Rodadas divergentes | Posições fora de ordem (de 120) | Resultados diferentes | Atraso até aplicar (ms) | Pacotes por comando | Duração da rodada (s) |
|---|---|---|---|---|---|---|---|
| sem atraso | fifo | 1/10 | 5,8 | 0,0 | 1 | 12,5 | 1,24 |
| sem atraso | **total** | **0/10** | **0,0** | **0,0** | 1 | 72,5 | 1,26 |
| atraso | fifo | 10/10 | 119,1 | 15,0 | 116 | 12,6 | 1,47 |
| atraso | **total** | **0/10** | **0,0** | **0,0** | 192 | 72,1 | 1,53 |
| atraso e perda | fifo | 10/10 | 120,0 | 15,1 | 553 | 17,4 | 3,17 |
| atraso e perda | **total** | **0/10** | **0,0** | **0,0** | 1422 | 98,0 | 3,85 |

- **Posições fora de ordem:** posições em que algum peer aplicou um comando diferente do peer 0.
- **Resultados diferentes:** comandos aceitos em uma réplica e recusados em outra.
- **Atraso até aplicar:** tempo entre um peer enviar um comando e aplicá-lo na própria réplica.

Exemplo de rodada com `fifo` e atraso: o saque `('WITHDRAW', 'B', 324)` foi aceito em cinco réplicas e recusado no peer 3, e as três contas terminaram com saldos diferentes. Com `total`, no cenário de atraso e perda, as seis réplicas terminam iguais:

```
Found 0 unordered message rounds
Total: 0 missing messages and 0 FIFO violations
Operations with different results between replicas: 0 of 120
  peer 0: {'A': 3379, 'B': 124, 'C': 7925}
  ...
  peer 5: {'A': 3379, 'B': 124, 'C': 7925}
Replicas are consistent: all accounts have the same balance everywhere
Deliveries out of (timestamp, sender) order: 0
```

### Teste de carga

Uma rodada com 500 comandos por peer (3000 no total), atraso e perda: 60.568 reenvios, 0 posições fora de ordem, 0 resultados diferentes e as seis réplicas iguais. A rodada durou 30 s.

## Execução na AWS

Rodamos o sistema em 6 instâncias EC2 t3.micro com Ubuntu 26.04, três em cada região:

- `sd-east-1`, `sd-east-2` e `sd-east-3` em us-east-1 (zona us-east-1a);
- `sd-west-1`, `sd-west-2` e `sd-west-3` em us-west-2 (zona us-west-2b).

A `sd-east-1` roda o GroupMngr, o comparisonServer e um peer. As outras cinco rodam só um peer. Todas usaram o mesmo código (commit `812d205`).

```mermaid
flowchart LR
  subgraph E["us-east-1"]
    E1["sd-east-1: GroupMngr, comparisonServer, peer 0"]
    E2["sd-east-2: peer 1"]
    E3["sd-east-3: peer 2"]
  end
  subgraph W["us-west-2"]
    W1["sd-west-1: peer 3"]
    W2["sd-west-2: peer 4"]
    W3["sd-west-3: peer 5"]
  end
  E <-- "multicast UDP 6789 e gRPC entre IPs públicos" --> W
```

Os números dos peers são a ordem de registro no GroupMngr, que nesta execução coincidiu com a ordem acima (conferida pelos IPs na saída do servidor).

Os peers sobem sem argumentos e registram o IP público, porque as máquinas estão em VPCs de regiões diferentes e só se alcançam por ele. Em cada região há um security group que libera TCP 5678 a 5680 e UDP 6789 apenas para os 6 IPs públicos (/32). Os IPs públicos mudam a cada sessão do Learner Lab, então as regras e as variáveis abaixo precisam ser refeitas a cada sessão.

### Como reproduzir

Em cada máquina, depois de clonar o repositório:

```bash
sudo apt update && sudo apt install -y python3-venv
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
```

Em todos os terminais, antes de subir cada processo:

```bash
export SERVER_ADDR=<IP público da sd-east-1>
export GROUPMNGR_ADDR=<IP público da sd-east-1>
export ORDERING=total NET_DELAY_MAX=0 LOSS_RATE=0
```

Depois, nesta ordem:

```bash
python GroupMngr.py                                             # sd-east-1, terminal 1
python peerCommunicatorUDP.py                                   # nas 6 máquinas
python -u comparisonServer.py | tee resultados/aws_total_atraso0.txt   # sd-east-1, terminal 2
```

No servidor digitamos `20` três vezes (3 rodadas de 20 comandos por peer, 120 por rodada) e depois `0`, que encerra todos os processos. Para outra configuração, trocamos os `export` e subimos tudo de novo, inclusive o GroupMngr. Fizemos 4 sessões: `ORDERING` igual a `total` e `fifo`, cada uma com `NET_DELAY_MAX` igual a 0 e 0,2. Na prática disparamos cada sessão do CloudShell, por SSH, com esses mesmos comandos.

### Resultados

Um valor por rodada, na ordem das rodadas. A saída completa de cada sessão está em [`resultados/`](resultados/), nos arquivos `aws_<ordem>_atraso<NET_DELAY_MAX>.txt`.

- **fifo, sem atraso:** 3/3 rodadas divergentes; resultados diferentes 5, 2 e 5; atraso até aplicar 0,3 ms nas três; 12,5 pacotes por comando nas três; rodadas de 1,35, 1,34 e 1,27 s.
- **total, sem atraso:** 0/3 rodadas divergentes; nenhum resultado diferente; atraso até aplicar 37,3, 37,4 e 35,9 ms; 72,5, 72,5 e 72,4 pacotes por comando; rodadas de 1,31, 1,34 e 1,27 s.
- **fifo, atraso de 0,2 s:** 3/3 rodadas divergentes; resultados diferentes 11, 0 e 4; atraso até aplicar 119,2, 113,3 e 120,4 ms; 12,5 pacotes por comando nas três; rodadas de 1,41, 1,41 e 1,49 s.
- **total, atraso de 0,2 s:** 0/3 rodadas divergentes; nenhum resultado diferente; atraso até aplicar 218,2, 217,8 e 216,1 ms; 71,8, 72,2 e 72,4 pacotes por comando; rodadas de 1,54, 1,69 e 1,86 s.

Em todas as rodadas não houve mensagem perdida, violação de FIFO nem reenvio. Com `total`, as 6 rodadas terminaram com `Deliveries out of (timestamp, sender) order: 0`.

![Saída do servidor: total e fifo sem atraso simulado](figuras/aws_terminal.png)

![Instâncias em us-east-1](figuras/aws_ec2_us-east-1.png)

![Instâncias em us-west-2](figuras/aws_ec2_us-west-2.png)

### Análise

**Com `fifo` as réplicas divergem mesmo sem atraso simulado.** Na máquina local, sem atraso, só 1 de 10 rodadas divergiu. Na AWS foram 3 de 3. A diferença é a rede: um comando enviado da us-east-1 chega antes aos peers da mesma região do que aos da us-west-2, e o contrário vale para os comandos do oeste. Assim, comandos concorrentes chegam em ordens diferentes de um lado e do outro. Isso aparece nos saldos, agrupados por região. Na rodada 3 de `aws_fifo_atraso0.txt`:

```
  peer 0: {'A': 1323, 'B': 922, 'C': 3735}
  peer 1: {'A': 1323, 'B': 922, 'C': 3735}
  peer 2: {'A': 1323, 'B': 922, 'C': 3735}
  peer 3: {'A': 1369, 'B': 1170, 'C': 3315}
  peer 4: {'A': 1369, 'B': 1170, 'C': 3315}
  peer 5: {'A': 1414, 'B': 1170, 'C': 3315}
Replicas DIVERGED: 3 of 3 accounts differ between replicas
```

Na mesma rodada, o saque `('WITHDRAW', 'B', 199)` do peer 1 foi aceito nos três peers do leste e recusado nos três do oeste. A divergência também pode acontecer sem nenhum comando recusado: na rodada 2 com atraso de 0,2 s, nenhum resultado foi diferente, mas as três contas terminaram diferentes, porque um rendimento aplicado antes ou depois de um depósito muda o saldo.

**Com `total` as réplicas terminam iguais nas 6 rodadas**, com ou sem atraso simulado e com os peers em duas regiões.

**O custo é o esperado pelo algoritmo.** Foram cerca de 72 pacotes por comando contra 12,5, por causa dos `CLOCK`. O atraso até aplicar subiu de 0,3 ms para cerca de 37 ms sem atraso simulado. Com `fifo`, o peer aplica o próprio comando assim que o recebe de si mesmo. Com `total`, ele espera chegar de cada peer, inclusive dos da outra região, uma mensagem com timestamp maior ou igual. Esse tempo vem da latência entre as regiões, que não medimos à parte. A duração da rodada quase não mudou, porque é dominada pela pausa sorteada de 10 a 100 ms entre os comandos de cada peer.

## Considerações sobre a garantia de consistência

**O que é garantido.** Todas as réplicas aplicam a mesma sequência de comandos e passam pelos mesmos estados. A ordem respeita a causalidade e a ordem de envio de cada peer. A ordem escolhida não é necessariamente a do relógio físico: entre comandos concorrentes, vale `(timestamp, remetente)`. Na [execução na AWS](#execução-na-aws), com peers em us-east-1 e us-west-2, `fifo` divergiu nas 6 rodadas, inclusive sem atraso simulado, e `total` manteve as réplicas iguais e a entrega em ordem `(timestamp, remetente)` nas 6.

**O que não é garantido.** As réplicas não mudam no mesmo instante, e a consulta lê só uma delas, sem passar pela ordem total. Por isso as leituras não são linearizáveis. No teste de carga, uma consulta da conta A **durante** a rodada deu respostas diferentes (de 65.844 a 89.395), porque cada réplica estava num ponto diferente da mesma sequência. Depois da rodada, as seis responderam igual. Para leituras atualizadas, a consulta teria que entrar no multicast como um comando.

**Custo.** Em troca da consistência:

- Cada comando gera um `CMD` para os `N` peers e um `CLOCK` de cada um dos outros `N-1` para os `N`, cerca de `N²` mensagens, cada uma com seu `ACK`. Com `N = 6`, foram 72 pacotes por comando contra 12,5. Esse crescimento limita a escalabilidade.
- Um comando só é aplicado depois de ouvir todos os peers, então o mais lento dita o ritmo. A espera cresce com o atraso e, principalmente, com a perda, porque um pacote perdido segura o fluxo daquele remetente até o reenvio (`RETRANSMIT_INTERVAL` de 0,5 s).

**Limitações e suposições.**

- Não há tolerância a falhas. Se um peer cai, ninguém recebe o seu relógio e a entrega para em todos: o sistema prefere parar a divergir. Resolver isso exigiria detecção de falhas e mudança de visão do grupo.
- O grupo é fixo durante a execução, e todos precisam estar registrados antes da primeira rodada.
- A réplica volta ao saldo inicial a cada rodada e não é salva em disco.
- Os experimentos de `experimentos.py` rodam em uma só máquina, com atraso e perda simulados, e os tempos deles não valem para uma rede real. A [execução na AWS](#execução-na-aws) completa esse ponto com uma rede real entre duas regiões, mas sem perda: não houve nenhum reenvio nas sessões.
- Os testes não provam a ausência de erros; a garantia vem do argumento da seção [Por que isso garante a mesma ordem](#por-que-isso-garante-a-mesma-ordem).

**Alternativa considerada.** Um sequenciador (um processo que numera todos os comandos) usaria cerca de `N` mensagens por comando, mas seria um ponto central de falha e gargalo. Escolhemos Lamport por ser descentralizado, como o restante do multicast.

## Integrantes (Grupo I)

Iury Alexandre Alves Bo (202103735), Rafael Nunes Moreira Costa (202107855) e Luis Henrique Alves Rosa (202103754).

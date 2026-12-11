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
| `constMP.py` | `ORDERING` (`total` ou `fifo`). `N`, `ORDERING`, `LOSS_RATE` e `NET_DELAY_MAX` podem vir de variáveis de ambiente. |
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

Em várias máquinas: ajuste `SERVER_ADDR`, `GROUPMNGR_ADDR` e `N` no `constMP.py`, libere as portas TCP 5678 a 5680 e a UDP 6789 (de preferência só para os IPs do grupo) e rode `python peerCommunicatorUDP.py` sem argumentos em cada máquina de peer.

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

## Considerações sobre a garantia de consistência

**O que é garantido.** Todas as réplicas aplicam a mesma sequência de comandos e passam pelos mesmos estados. A ordem respeita a causalidade e a ordem de envio de cada peer. A ordem escolhida não é necessariamente a do relógio físico: entre comandos concorrentes, vale `(timestamp, remetente)`.

**O que não é garantido.** As réplicas não mudam no mesmo instante, e a consulta lê só uma delas, sem passar pela ordem total. Por isso as leituras não são linearizáveis. No teste de carga, uma consulta da conta A **durante** a rodada deu respostas diferentes (de 65.844 a 89.395), porque cada réplica estava num ponto diferente da mesma sequência. Depois da rodada, as seis responderam igual. Para leituras atualizadas, a consulta teria que entrar no multicast como um comando.

**Custo.** Em troca da consistência:

- Cada comando gera um `CMD` para os `N` peers e um `CLOCK` de cada um dos outros `N-1` para os `N`, cerca de `N²` mensagens, cada uma com seu `ACK`. Com `N = 6`, foram 72 pacotes por comando contra 12,5. Esse crescimento limita a escalabilidade.
- Um comando só é aplicado depois de ouvir todos os peers, então o mais lento dita o ritmo. A espera cresce com o atraso e, principalmente, com a perda, porque um pacote perdido segura o fluxo daquele remetente até o reenvio (`RETRANSMIT_INTERVAL` de 0,5 s).

**Limitações e suposições.**

- Não há tolerância a falhas. Se um peer cai, ninguém recebe o seu relógio e a entrega para em todos: o sistema prefere parar a divergir. Resolver isso exigiria detecção de falhas e mudança de visão do grupo.
- O grupo é fixo durante a execução, e todos precisam estar registrados antes da primeira rodada.
- A réplica volta ao saldo inicial a cada rodada e não é salva em disco.
- Os experimentos rodam em uma só máquina, com atraso e perda simulados. Eles evidenciam a corretude e o custo relativo, mas os tempos não valem para uma rede real.
- Os testes não provam a ausência de erros; a garantia vem do argumento da seção [Por que isso garante a mesma ordem](#por-que-isso-garante-a-mesma-ordem).

**Alternativa considerada.** Um sequenciador (um processo que numera todos os comandos) usaria cerca de `N` mensagens por comando, mas seria um ponto central de falha e gargalo. Escolhemos Lamport por ser descentralizado, como o restante do multicast.

## Integrantes (Grupo I)

Iury Alexandre Alves Bo (202103735), Rafael Nunes Moreira Costa (202107855) e Luis Henrique Alves Rosa (202103754).

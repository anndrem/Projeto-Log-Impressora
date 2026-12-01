# Monitor de Impressão em Rede Local (IPP + SNMP)

Painel web e API local desenvolvidos em **Python (FastAPI)** para monitorar em tempo real a fila de impressão, o histórico de trabalhos e o contador físico de páginas de uma impressora de rede, sem depender de acesso administrativo ao painel web interno do equipamento (EWS) ou de agentes instalados nas demais estações.

---

## Como Funciona (Arquitetura Híbrida)

Em ambientes onde as estações estão configuradas com protocolos mistos, a leitura de apenas uma interface costuma deixar parte do volume sem registro. Para cobrir os dois cenários sem bibliotecas externas pesadas, o coletor combina dois protocolos padrão de rede:

1. **Coleta de Metadados via IPP (Porta TCP `631`):**
   Consulta as operações IPP `Get-Jobs` (`completed` e `not-completed`) para capturar trabalhos enviados por estações configuradas com driver IPP/IPPS, registrando **título do documento**, **usuário**, **quantidade de folhas** e **status da fila ativa**.
2. **Leitura do Contador Físico via SNMP (Porta UDP `161`):**
   Consulta o OID padrão `1.3.6.1.2.1.43.10.2.1.4.1.1` (`prtMarkerLifeCount`) utilizando apenas o módulo nativo `socket` do Python. Quando uma estação configurada via **Porta TCP/IP Padrão (`TCP/9100`)** ou **WSD** imprime diretamente no motor da impressora sem passar pela fila IPP, a variação no contador físico é detectada e registrada automaticamente com horário e número exato de páginas.
3. **Sincronização entre Protocolos:**
   Como o sensor físico incrementa o contador SNMP no instante em que o papel sai e a fila IPP geralmente leva de 1 a 2 segundos para atualizar o status do trabalho, o coletor aguarda **2 ciclos de verificação** (~4 segundos) antes de consolidar um registro como `TCP/9100`, evitando que impressões IPP sejam classificadas por engano como diretas.

---

## Estrutura de Arquivos

```text
projetoImpressora/
├── README.md
└── src/
    ├── .env                 # Configurações locais da impressora (não versionar)
    ├── index.html           # Painel web com KPIs, filtros e etiquetas de protocolo
    ├── main.py              # Servidor FastAPI, parser IPP/SNMP e coletor em segundo plano
    └── logs/
        └── impressoes.txt   # Histórico persistido em formato JSON Lines (NDJSON)

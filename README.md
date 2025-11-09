## README: Como implementar o cliente (PT-BR)

Este repositório contém apenas a parte do servidor UDP. Use este README como referência completa para quem vai implementar o cliente.

Visão rápida
- Protocolo: UDP (DatagramSocket). Porta padrão do servidor: 1500.
- Chunk máximo recomendado: 60000 bytes.
- Mensagens: cabeçalho texto (UTF-8) terminado por uma linha em branco ("\n\n"). Se houver dados binários, eles começam imediatamente após esse separador.

Contrato (API) sugerido para o cliente — métodos e assinaturas (Java)

Sugiro expor uma classe cliente com a seguinte API de alto nível. Os nomes e tipos são apenas sugestão — mantenha a semântica.

- public class UdpFileClient {
  - public UdpFileClient(String serverHost, int serverPort) throws IOException
    - Construtor: cria sockets internos (um socket principal e um socket opcional para downloads/ops longas).
  - public void register() throws IOException, TimeoutException
    - Envia `REGISTER\n\n` e espera `REGISTERED\n\n`.
  - public List<String> listFiles() throws IOException, TimeoutException
    - Envia `LIST\n\n` e retorna a lista de nomes do servidor.
  - public void upload(File file, int timeoutMs, int maxRetries, Consumer<Integer> progress) throws IOException
    - Divide o arquivo em chunks (<= CHUNK_SIZE), envia cada chunk com cabeçalho `UPLOAD\n<filename>\n<seq>\n<total>\n\n` + bytes, aguarda `ACK\n<filename>\n<seq>\n\n` antes de prosseguir. Usa timeout e retries por chunk.
  - public void download(String filename, File dest, int timeoutMs, int maxRetries, Consumer<Integer> progress) throws IOException
    - Envia `DOWNLOAD\n<filename>\n\n`, recebe pacotes `FILEDATA` e reconstroi o arquivo local. Se faltar chunks após timeout, usa `GETCHUNK\n<filename>\n<seq>\n\n` para recuperar.
  - public byte[] getChunk(String filename, int seq, int timeoutMs) throws IOException, TimeoutException
    - Envia `GETCHUNK` e retorna bytes do chunk (ou null se não encontrado).
  - public void listenNotifications(Consumer<NotifyEvent> handler) throws IOException
    - Mantém um listener para `NOTIFY\n<filename>\n<operation>\n\n` e chama o handler quando chegar.
  - public void close()
    - Fecha sockets e recursos.
- }

Detalhes do comportamento esperado (contrato + erros)
- Timeouts e retries: por padrão use timeout=1000 ms e maxRetries=3. Ajuste para redes lentas (2000–3000 ms).
- Correspondência de pacotes: sempre valide `filename` e `seq` no ACK/FILEDATA para associar respostas à operação correta.
- Erros do servidor: o servidor pode enviar `ERROR\n<mensagem>\n\n` — trate exibindo ao usuário e terminando a operação se apropriado.

Formato das mensagens (exemplos)
- UPLOAD (por chunk):
  Header (UTF-8):
    UPLOAD\n<filename>\n<seq>\n<total>\n\n
  Em seguida, os bytes do chunk.

- ACK (resposta a cada chunk):
  ACK\n<filename>\n<seq>\n\n

- DOWNLOAD (pedido):
  DOWNLOAD\n<filename>\n\n
  Resposta: sequência de pacotes FILEDATA.

- FILEDATA (chunk enviado pelo servidor):
  FILEDATA\n<filename>\n<seq>\n<total>\n\n + [bytes do chunk]

- GETCHUNK (pedido de reenvio):
  GETCHUNK\n<filename>\n<seq>\n\n

- NOTIFY (servidor para clientes registrados):
  NOTIFY\n<filename>\n<operation>\n\n

Parsing: localizar o final do cabeçalho
- Procure o primeiro índice de "\n\n" (ou CRLF-CRLF) nos bytes do pacote. Tudo antes é o cabeçalho texto (UTF-8). Tudo depois é o corpo binário.

Exemplo rápido de helpers (pseudo-Java)
- findHeaderEnd(byte[] dados, int len): retorna offset do início do corpo ou -1.
- buildUploadPacket(String filename, int seq, int total, byte[] chunk): concatena header UTF-8 + chunk bytes.

Fluxos detalhados

Upload (recomendações práticas)
1. Ler o arquivo e dividir em N chunks com tamanho <= 60000.
2. Para i = 0..N-1:
   a) montar header: `UPLOAD\n` + filename + `\n` + i + `\n` + N + `\n\n`.
   b) enviar o pacote (header + chunk) ao servidor.
   c) esperar `ACK\n<filename>\n<i>\n\n` no mesmo socket com timeout.
   d) se timeout, reenviar até `maxRetries`; se exceder, abortar o upload e informar o usuário.
3. Ao receber ACK do último chunk, considerar upload concluído. O servidor irá gravar o arquivo em `server_files/` e enviar `NOTIFY` para clientes registrados.

Download (recomendações práticas)
1. Criar um DatagramSocket dedicado ao download (isso facilita timeouts e concorrência).
2. Enviar `DOWNLOAD\n<filename>\n\n`.
3. Receber pacotes `FILEDATA` e armazená-los num mapa por índice.
*** End Patch
5. Se após um tempo faltarem seqs, enviar `GETCHUNK` para cada seq faltante e aguardar respostas com retries.

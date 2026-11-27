import java.io.File;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ServidorArquivos {

    static final File PASTA = new File("arquivos_servidor");
    static DatagramSocket socket;
    static final AtomicInteger proximoId = new AtomicInteger(1);

    static final Map<String, Long> ultimoContato = new ConcurrentHashMap<>();
    static final Map<String, InetAddress> enderecos = new ConcurrentHashMap<>();
    static final Map<String, Integer> portas = new ConcurrentHashMap<>();

    static final Map<Integer, Upload> uploads = new HashMap<>();

    static final Map<Integer, Boolean> concluidos = new HashMap<>();

    static final Map<Integer, BlockingQueue<Protocolo.Pacote>> filasDownload = new ConcurrentHashMap<>();

    static class Upload {
        int id;
        String nome, hash;
        long tamanho;
        byte[][] fragmentos;
        int recebidos = 0;
        int ultimoRecebido = -1;
    }

    // recebe todos os datagramas
    public static void main(String[] args) throws IOException {
        int porta = (args.length > 0) ? Integer.parseInt(args[0]) : 5000;
        PASTA.mkdirs();
        socket = new DatagramSocket(porta);
        Log.registrar(null, 0, "INICIO", "OK", "Servidor na porta " + porta
                + " | pasta: " + PASTA.getAbsolutePath());

        byte[] buffer = new byte[Protocolo.TAM_BUFFER];
        while (true) {
            DatagramPacket dp = new DatagramPacket(buffer, buffer.length);
            socket.receive(dp);
            try {
                Protocolo.Pacote p = Protocolo.ler(dp);
                String chave = p.endereco.getHostAddress() + ":" + p.porta;
                ultimoContato.put(chave, System.currentTimeMillis());
                tratar(p, chave);
            } catch (Exception e) {
                Log.registrar(dp.getAddress(), dp.getPort(), "PACOTE", "ERRO",
                        "Datagrama inválido: " + e.getMessage());
            }
        }
    }

    static void tratar(Protocolo.Pacote p, String chave) throws IOException {
        switch (p.tipo) {
            case Protocolo.REGISTER:
                enderecos.put(chave, p.endereco);
                portas.put(chave, p.porta);
                Log.registrar(p.endereco, p.porta, "REGISTER", "OK", "Cliente conectado: " + p.texto());
                responder(p, Protocolo.ACK, 0, Protocolo.CONTROLE, "");
                responder(p, Protocolo.LIST, 0, Protocolo.CONTROLE, listaArquivos());
                break;

            case Protocolo.LIST:
                enderecos.put(chave, p.endereco);
                portas.put(chave, p.porta);
                responder(p, Protocolo.LIST, 0, Protocolo.CONTROLE, listaArquivos());
                break;

            case Protocolo.UPLOAD:
                iniciarUpload(p);
                break;

            case Protocolo.DATA:
                receberFragmento(p);
                break;

            case Protocolo.DOWNLOAD:
                iniciarDownload(p);
                break;

            case Protocolo.ACK:
            case Protocolo.ERROR:

                BlockingQueue<Protocolo.Pacote> fila = filasDownload.get(p.idTransferencia);
                if (fila != null) fila.add(p);
                break;

            default:
                responderErro(p, 0, Protocolo.ERR_TRANSFERENCIA_INVALIDA, "Comando desconhecido");
        }
    }

    // Upload
    static void iniciarUpload(Protocolo.Pacote p) throws IOException {
        String[] campos = p.texto().split("\n");
        String nome = campos[0];

        Upload u = new Upload();
        u.id = proximoId.getAndIncrement();
        u.nome = nome;
        u.tamanho = Long.parseLong(campos[1]);
        u.fragmentos = new byte[Integer.parseInt(campos[2])][];
        u.hash = campos[3];
        uploads.put(u.id, u);

        Log.registrar(p.endereco, p.porta, "UPLOAD", "INICIO", "id=" + u.id + " arquivo=" + nome
                + " tamanho=" + u.tamanho + " fragmentos=" + u.fragmentos.length);
        responder(p, Protocolo.ACK, u.id, Protocolo.CONTROLE, "");
    }

    static void receberFragmento(Protocolo.Pacote p) throws IOException {
        Upload u = uploads.get(p.idTransferencia);

        if (u == null) {

            Boolean ok = concluidos.get(p.idTransferencia);
            if (ok != null && ok) {
                responder(p, Protocolo.ACK, p.idTransferencia, p.fragmento, "");
            } else if (ok != null) {
                responderErro(p, p.idTransferencia, Protocolo.ERR_HASH_INVALIDO, "Hash não confere");
            } else {
                responderErro(p, p.idTransferencia, Protocolo.ERR_TRANSFERENCIA_INVALIDA,
                        "Transferência desconhecida");
            }
            return;
        }

        int i = p.fragmento;

        // fragmento duplicado
        if (u.fragmentos[i] != null) {

            Log.registrar(p.endereco, p.porta, "DATA", "DUPLICADO",
                    "id=" + u.id + " fragmento " + i + " recebido de novo (retransmissão do cliente)");
            responder(p, Protocolo.ACK, u.id, i, "");
            return;
        }

        // fora de ordem
        if (i != u.ultimoRecebido + 1) {

            Log.registrar(p.endereco, p.porta, "DATA", "FORA_DE_ORDEM",
                    "id=" + u.id + " esperado " + (u.ultimoRecebido + 1) + ", chegou " + i);
        }
        u.fragmentos[i] = p.payload;
        u.recebidos++;
        u.ultimoRecebido = Math.max(u.ultimoRecebido, i);

        if (u.recebidos < u.fragmentos.length) {
            responder(p, Protocolo.ACK, u.id, i, "");
            return;
        }

        uploads.remove(u.id);
        byte[] arquivo = Protocolo.remontar(u.fragmentos);
        String hash = Protocolo.sha256(arquivo);

        if (!hash.equals(u.hash)) {
            concluidos.put(u.id, false);
            Log.registrar(p.endereco, p.porta, "UPLOAD", "ERRO", "id=" + u.id + " " + u.nome
                    + " hash não confere (arquivo corrompido), descartado");
            responderErro(p, u.id, Protocolo.ERR_HASH_INVALIDO, "Hash não confere");
            return;
        }

        File destino = nomeLivre(u.nome);
        Files.write(destino.toPath(), arquivo);
        concluidos.put(u.id, true);
        String obs = destino.getName().equals(u.nome) ? "" : " (nome duplicado, renomeado)";
        Log.registrar(p.endereco, p.porta, "UPLOAD", "OK", "id=" + u.id + " salvo como "
                + destino.getName() + obs + " | " + arquivo.length + " bytes | sha256 ok");
        responder(p, Protocolo.ACK, u.id, i, "");

        enviarUpdateList();
    }

    static File nomeLivre(String nome) {
        File f = new File(PASTA, nome);
        if (!f.exists()) return f;
        int ponto = nome.lastIndexOf('.');
        String base = (ponto > 0) ? nome.substring(0, ponto) : nome;
        String ext = (ponto > 0) ? nome.substring(ponto) : "";
        for (int n = 1; ; n++) {
            f = new File(PASTA, base + " (" + n + ")" + ext);
            if (!f.exists()) return f;
        }
    }

    // Download
    static void iniciarDownload(Protocolo.Pacote p) throws IOException {
        String nome = p.texto();
        File arquivo = new File(PASTA, nome);

        if (!arquivo.isFile()) {
            Log.registrar(p.endereco, p.porta, "DOWNLOAD", "ERRO", "Arquivo inexistente: " + nome);
            responderErro(p, 0, Protocolo.ERR_ARQUIVO_INEXISTENTE, "Arquivo inexistente: " + nome);
            return;
        }

        int id = proximoId.getAndIncrement();
        filasDownload.put(id, new LinkedBlockingQueue<>());
        // uma thread por download
        new Thread(() -> enviarArquivo(p.endereco, p.porta, id, arquivo)).start();
    }

    static void enviarArquivo(InetAddress ip, int porta, int id, File arquivo) {
        try {
            byte[] dados = Files.readAllBytes(arquivo.toPath());
            int n = Protocolo.numFragmentos(dados.length);
            String meta = arquivo.getName() + "\n" + dados.length + "\n" + n + "\n" + Protocolo.sha256(dados);
            Log.registrar(ip, porta, "DOWNLOAD", "INICIO", "id=" + id + " arquivo=" + arquivo.getName()
                    + " tamanho=" + dados.length + " fragmentos=" + n);

            byte[] metaBytes = meta.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            if (!enviarConfiavel(ip, porta, Protocolo.DOWNLOAD, id, Protocolo.CONTROLE, metaBytes)) return;

            for (int i = 0; i < n; i++) {
                if (!enviarConfiavel(ip, porta, Protocolo.DATA, id, i, Protocolo.fragmento(dados, i))) return;
            }
            Log.registrar(ip, porta, "DOWNLOAD", "OK", "id=" + id + " " + arquivo.getName() + " enviado");
        } catch (Exception e) {
            Log.registrar(ip, porta, "DOWNLOAD", "ERRO", "id=" + id + " " + e.getMessage());
        } finally {
            filasDownload.remove(id);
        }
    }

    // envia e espera o ACK, retransmite se der timeout
    static boolean enviarConfiavel(InetAddress ip, int porta, byte tipo, int id, int frag, byte[] payload)
            throws Exception {
        BlockingQueue<Protocolo.Pacote> fila = filasDownload.get(id);
        for (int tentativa = 1; tentativa <= Protocolo.MAX_TENTATIVAS; tentativa++) {
            if (tentativa > 1) {
                Log.registrar(ip, porta, "DATA", "RETRANSMISSAO",
                        "id=" + id + " fragmento " + frag + " tentativa " + tentativa);
            }
            Protocolo.enviar(socket, ip, porta, tipo, id, frag, payload);

            long limite = System.currentTimeMillis() + Protocolo.TIMEOUT_MS;
            while (true) {
                long resta = limite - System.currentTimeMillis();
                if (resta <= 0) break;
                Protocolo.Pacote r = fila.poll(resta, TimeUnit.MILLISECONDS);
                if (r == null) break;
                if (r.tipo == Protocolo.ERROR) {
                    Log.registrar(ip, porta, "DOWNLOAD", "ERRO", "id=" + id + " cliente informou: " + r.texto());
                    return false;
                }
                if (r.tipo == Protocolo.ACK && r.fragmento == frag) return true;

            }
            Log.registrar(ip, porta, "DATA", "TIMEOUT", "id=" + id + " sem ACK do fragmento " + frag);
        }
        Log.registrar(ip, porta, "DOWNLOAD", "ERRO", "id=" + id + " abortado após "
                + Protocolo.MAX_TENTATIVAS + " tentativas (cliente não responde)");
        return false;
    }

    // Lista de arquivos
    static String listaArquivos() {
        File[] arquivos = PASTA.listFiles(File::isFile);
        if (arquivos == null) return "";
        Arrays.sort(arquivos);
        StringBuilder sb = new StringBuilder();
        for (File f : arquivos) {
            sb.append(f.getName()).append('\t').append(f.length()).append('\n');
        }
        return sb.toString();
    }

    static void enviarUpdateList() throws IOException {
        String lista = listaArquivos();
        long agora = System.currentTimeMillis();
        int enviados = 0;
        for (String chave : enderecos.keySet()) {
            Long ultimo = ultimoContato.get(chave);
            if (ultimo == null || agora - ultimo > 15000) {
                enderecos.remove(chave);
                continue;
            }
            Protocolo.enviar(socket, enderecos.get(chave), portas.get(chave),
                    Protocolo.UPDATE_LIST, 0, Protocolo.CONTROLE, lista);
            enviados++;
        }
        Log.registrar(null, 0, "UPDATE_LIST", "OK", "Lista enviada para " + enviados + " cliente(s)");
    }

    static void responder(Protocolo.Pacote p, byte tipo, int id, int frag, String texto) throws IOException {
        Protocolo.enviar(socket, p.endereco, p.porta, tipo, id, frag, texto);
    }

    static void responderErro(Protocolo.Pacote p, int id, int codigo, String msg) throws IOException {
        Log.registrar(p.endereco, p.porta, "ERROR", "ENVIADO", codigo + " " + msg);
        responder(p, Protocolo.ERROR, id, Protocolo.CONTROLE, codigo + "\n" + msg);
    }
}

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.security.MessageDigest;

public class Protocolo {

    // tipos de mensagem
    public static final byte REGISTER    = 1;
    public static final byte LIST        = 2;
    public static final byte UPLOAD      = 3;
    public static final byte DATA        = 4;
    public static final byte DOWNLOAD    = 5;
    public static final byte UPDATE_LIST = 6;
    public static final byte ERROR       = 7;
    public static final byte ACK         = 8;

    public static final int ERR_ARQUIVO_INEXISTENTE   = 404;
    public static final int ERR_TRANSFERENCIA_INVALIDA = 400;
    public static final int ERR_HASH_INVALIDO         = 422;

    public static final int TAM_FRAGMENTO = 1024;
    public static final int TIMEOUT_MS    = 500;
    public static final int MAX_TENTATIVAS = 5;
    public static final int TAM_BUFFER    = 65535;

    public static final int CONTROLE = -1;

    public static class Pacote {
        public byte tipo;
        public int idTransferencia;
        public int fragmento;
        public byte[] payload;
        public InetAddress endereco;
        public int porta;

        public String texto() {
            return new String(payload, java.nio.charset.StandardCharsets.UTF_8);
        }
    }

    // cabeçalho
    public static byte[] montar(byte tipo, int id, int fragmento, byte[] payload) {
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bos);
            out.writeByte(tipo);
            out.writeInt(id);
            out.writeInt(fragmento);
            out.writeShort(payload.length);
            out.write(payload);
            return bos.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public static Pacote ler(DatagramPacket dp) throws IOException {
        DataInputStream in = new DataInputStream(
                new ByteArrayInputStream(dp.getData(), 0, dp.getLength()));
        Pacote p = new Pacote();
        p.tipo = in.readByte();
        p.idTransferencia = in.readInt();
        p.fragmento = in.readInt();
        int tamanho = in.readUnsignedShort();
        p.payload = new byte[tamanho];
        in.readFully(p.payload);
        p.endereco = dp.getAddress();
        p.porta = dp.getPort();
        return p;
    }

    public static void enviar(DatagramSocket socket, InetAddress destino, int porta,
                              byte tipo, int id, int fragmento, byte[] payload) throws IOException {
        byte[] dados = montar(tipo, id, fragmento, payload);
        socket.send(new DatagramPacket(dados, dados.length, destino, porta));
    }

    public static void enviar(DatagramSocket socket, InetAddress destino, int porta,
                              byte tipo, int id, int fragmento, String texto) throws IOException {
        enviar(socket, destino, porta, tipo, id, fragmento,
                texto.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    public static int numFragmentos(long tamanho) {
        return (int) Math.max(1, (tamanho + TAM_FRAGMENTO - 1) / TAM_FRAGMENTO);
    }

    public static byte[] fragmento(byte[] arquivo, int i) {
        int inicio = i * TAM_FRAGMENTO;
        int fim = Math.min(arquivo.length, inicio + TAM_FRAGMENTO);
        byte[] f = new byte[Math.max(0, fim - inicio)];
        System.arraycopy(arquivo, inicio, f, 0, f.length);
        return f;
    }

    public static byte[] remontar(byte[][] fragmentos) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        for (byte[] f : fragmentos) {
            bos.write(f, 0, f.length);
        }
        return bos.toByteArray();
    }

    public static String sha256(byte[] dados) {
        try {
            byte[] h = MessageDigest.getInstance("SHA-256").digest(dados);
            StringBuilder sb = new StringBuilder();
            for (byte b : h) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}

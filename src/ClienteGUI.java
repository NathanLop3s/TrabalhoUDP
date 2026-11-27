import java.awt.BorderLayout;
import java.awt.FlowLayout;
import java.awt.GridLayout;
import java.io.File;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.file.Files;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import javax.swing.*;

public class ClienteGUI extends JFrame {

    private static final long serialVersionUID = 1L;

    // Rede
    private DatagramSocket socket;
    private InetAddress servidorIp;
    private int servidorPorta;

    private final BlockingQueue<Protocolo.Pacote> respostas = new LinkedBlockingQueue<>();
    private volatile long ultimoContato = 0;
    private volatile boolean conectado = false;
    private volatile boolean conexaoPerdida = false;

    private final Object trava = new Object();
    private int downloadId = -1;
    private byte[][] downloadFragmentos;
    private int downloadRecebidos;
    private long downloadUltimoPacote;
    private int ultimoDownloadConcluido = -1;
    private boolean esperandoDownload = false;

    // Tela
    private final JTextField campoIp = new JTextField("127.0.0.1", 12);
    private final JTextField campoPorta = new JTextField("5000", 5);
    private final JButton botaoConectar = new JButton("Conectar");
    private final DefaultListModel<String> modeloLista = new DefaultListModel<>();
    private final JList<String> listaArquivos = new JList<>(modeloLista);
    private final List<String> nomesArquivos = new ArrayList<>();
    private final JLabel arquivoEscolhido = new JLabel("Nenhum arquivo selecionado");
    private final JButton botaoEscolher = new JButton("Escolher arquivo...");
    private final JButton botaoUpload = new JButton("Upload");
    private final JButton botaoDownload = new JButton("Download");
    private final JProgressBar progresso = new JProgressBar(0, 100);
    private final JTextArea mensagens = new JTextArea(8, 50);
    private final JLabel status = new JLabel("Desconectado");
    private File arquivoSelecionado;

    public ClienteGUI() {
        super("Cliente de Arquivos UDP");
        montarTela();
        botaoConectar.addActionListener(e -> new Thread(this::conectar).start());
        botaoEscolher.addActionListener(e -> escolherArquivo());
        botaoUpload.addActionListener(e -> {
            if (arquivoSelecionado == null) { mensagem("Escolha um arquivo primeiro."); return; }
            File f = arquivoSelecionado;
            new Thread(() -> upload(f)).start();
        });
        botaoDownload.addActionListener(e -> {
            int i = listaArquivos.getSelectedIndex();
            if (i < 0) { mensagem("Selecione um arquivo da lista."); return; }
            String nome = nomesArquivos.get(i);
            new Thread(() -> download(nome)).start();
        });
        habilitarTransferencia(false);
    }

    private void montarTela() {
        JPanel topo = new JPanel(new FlowLayout(FlowLayout.LEFT));
        topo.add(new JLabel("Servidor IP:"));
        topo.add(campoIp);
        topo.add(new JLabel("Porta:"));
        topo.add(campoPorta);
        topo.add(botaoConectar);

        JPanel centro = new JPanel(new BorderLayout(5, 5));
        centro.setBorder(BorderFactory.createTitledBorder("Arquivos no servidor (atualiza sozinha)"));
        listaArquivos.setSelectionMode(ListSelectionModel.SINGLE_SELECTION);
        centro.add(new JScrollPane(listaArquivos), BorderLayout.CENTER);

        JPanel acoes = new JPanel(new GridLayout(3, 1, 5, 5));
        JPanel linhaUpload = new JPanel(new FlowLayout(FlowLayout.LEFT));
        linhaUpload.add(botaoEscolher);
        linhaUpload.add(botaoUpload);
        linhaUpload.add(arquivoEscolhido);
        JPanel linhaDownload = new JPanel(new FlowLayout(FlowLayout.LEFT));
        linhaDownload.add(botaoDownload);
        linhaDownload.add(new JLabel("(baixa o arquivo selecionado na lista)"));
        progresso.setStringPainted(true);
        acoes.add(linhaUpload);
        acoes.add(linhaDownload);
        acoes.add(progresso);
        centro.add(acoes, BorderLayout.SOUTH);

        mensagens.setEditable(false);
        JPanel baixo = new JPanel(new BorderLayout());
        baixo.setBorder(BorderFactory.createTitledBorder("Mensagens"));
        baixo.add(new JScrollPane(mensagens), BorderLayout.CENTER);
        baixo.add(status, BorderLayout.SOUTH);

        JPanel tudo = new JPanel(new BorderLayout(5, 5));
        tudo.add(topo, BorderLayout.NORTH);
        tudo.add(centro, BorderLayout.CENTER);
        tudo.add(baixo, BorderLayout.SOUTH);
        setContentPane(tudo);
        setDefaultCloseOperation(EXIT_ON_CLOSE);
        pack();
        setLocationRelativeTo(null);
    }

    // Conexão
    private void conectar() {
        try {
            servidorIp = InetAddress.getByName(campoIp.getText().trim());
            servidorPorta = Integer.parseInt(campoPorta.getText().trim());
            if (socket == null) {
                socket = new DatagramSocket();
                new Thread(this::receber, "receptora").start();
                new Thread(this::heartbeat, "heartbeat").start();
            }
            mensagem("Conectando a " + servidorIp.getHostAddress() + ":" + servidorPorta + "...");
            respostas.clear();
            String id = "cliente-" + System.getProperty("user.name") + "-" + socket.getLocalPort();
            Protocolo.Pacote r = enviarEsperar(Protocolo.REGISTER, 0, Protocolo.CONTROLE,
                    id.getBytes("UTF-8"), p -> p.tipo == Protocolo.ACK);
            if (r == null) {
                conectado = false;
                mensagem("ERRO: servidor indisponível (sem resposta após "
                        + Protocolo.MAX_TENTATIVAS + " tentativas).");
                setStatus("Servidor indisponível");
                return;
            }
            conectado = true;
            conexaoPerdida = false;
            mensagem("Conectado como " + id);
            setStatus("Conectado a " + servidorIp.getHostAddress() + ":" + servidorPorta);
            habilitarTransferencia(true);
        } catch (Exception e) {
            mensagem("ERRO ao conectar: " + e.getMessage());
        }
    }

    private void receber() {
        byte[] buffer = new byte[Protocolo.TAM_BUFFER];
        while (true) {
            try {
                DatagramPacket dp = new DatagramPacket(buffer, buffer.length);
                socket.receive(dp);
                Protocolo.Pacote p = Protocolo.ler(dp);
                ultimoContato = System.currentTimeMillis();
                if (conexaoPerdida) {
                    conexaoPerdida = false;
                    setStatus("Conectado a " + servidorIp.getHostAddress() + ":" + servidorPorta);
                }

                switch (p.tipo) {
                    case Protocolo.LIST:
                        atualizarLista(p.texto());
                        break;
                    case Protocolo.UPDATE_LIST:
                        atualizarLista(p.texto());
                        mensagem("Lista de arquivos atualizada pelo servidor.");
                        break;
                    case Protocolo.DOWNLOAD:
                        synchronized (trava) {
                            if (esperandoDownload && downloadId == -1) {

                                downloadId = p.idTransferencia;
                                downloadFragmentos = new byte[Integer.parseInt(p.texto().split("\n")[2])][];
                                downloadRecebidos = 0;
                                downloadUltimoPacote = System.currentTimeMillis();
                                esperandoDownload = false;
                                respostas.add(p);
                            }
                            if (p.idTransferencia != downloadId) break;
                        }
                        Protocolo.enviar(socket, servidorIp, servidorPorta, Protocolo.ACK,
                                p.idTransferencia, Protocolo.CONTROLE, new byte[0]);
                        break;
                    case Protocolo.DATA:
                        receberFragmento(p);
                        break;
                    case Protocolo.ACK:
                    case Protocolo.ERROR:
                        respostas.add(p);
                        break;
                }
            } catch (Exception e) {

            }
        }
    }

    // vê se o servidor ainda responde
    private void heartbeat() {
        while (true) {
            try {
                Thread.sleep(3000);
                if (!conectado) continue;
                Protocolo.enviar(socket, servidorIp, servidorPorta, Protocolo.LIST, 0,
                        Protocolo.CONTROLE, new byte[0]);
                if (!conexaoPerdida && System.currentTimeMillis() - ultimoContato > 15000) {
                    conexaoPerdida = true;
                    mensagem("ERRO: conexão com o servidor perdida (sem resposta há 15 s).");
                    setStatus("Conexão perdida");
                }
            } catch (Exception e) {

            }
        }
    }

    // Upload
    private void upload(File arquivo) {
        habilitarTransferencia(false);
        try {
            byte[] dados = Files.readAllBytes(arquivo.toPath());
            int n = Protocolo.numFragmentos(dados.length);
            String hash = Protocolo.sha256(dados);
            mensagem("Upload de " + arquivo.getName() + " (" + dados.length + " bytes, " + n + " fragmentos)");
            progresso(0);
            respostas.clear();

            String meta = arquivo.getName() + "\n" + dados.length + "\n" + n + "\n" + hash;
            Protocolo.Pacote r = enviarEsperar(Protocolo.UPLOAD, 0, Protocolo.CONTROLE, meta.getBytes("UTF-8"),
                    p -> p.tipo == Protocolo.ERROR || (p.tipo == Protocolo.ACK && p.idTransferencia > 0));
            if (!respostaOk(r)) return;
            int id = r.idTransferencia;

            for (int i = 0; i < n; i++) {
                final int frag = i;
                r = enviarEsperar(Protocolo.DATA, id, i, Protocolo.fragmento(dados, i),
                        p -> p.idTransferencia == id
                                && (p.tipo == Protocolo.ERROR || (p.tipo == Protocolo.ACK && p.fragmento == frag)));
                if (!respostaOk(r)) return;
                progresso((i + 1) * 100 / n);
            }
            mensagem("SUCESSO: upload de " + arquivo.getName() + " concluído.");
        } catch (Exception e) {
            mensagem("ERRO no upload: " + e.getMessage());
        } finally {
            habilitarTransferencia(true);
        }
    }

    // Download
    private void download(String nome) {
        habilitarTransferencia(false);
        try {
            mensagem("Download de " + nome + "...");
            progresso(0);
            respostas.clear();
            synchronized (trava) { esperandoDownload = true; downloadId = -1; }

            Protocolo.Pacote r = enviarEsperar(Protocolo.DOWNLOAD, 0, Protocolo.CONTROLE, nome.getBytes("UTF-8"),
                    p -> p.tipo == Protocolo.DOWNLOAD || p.tipo == Protocolo.ERROR);
            if (!respostaOk(r)) return;

            String[] meta = r.texto().split("\n");
            int n = Integer.parseInt(meta[2]);
            String hash = meta[3];

            long limite = (long) Protocolo.TIMEOUT_MS * (Protocolo.MAX_TENTATIVAS + 2);
            synchronized (trava) {
                while (downloadRecebidos < n) {
                    if (System.currentTimeMillis() - downloadUltimoPacote > limite) {
                        mensagem("ERRO: conexão perdida durante o download.");
                        return;
                    }
                    trava.wait(500);
                }
            }

            byte[] arquivo = Protocolo.remontar(downloadFragmentos);
            if (!Protocolo.sha256(arquivo).equals(hash)) {
                mensagem("ERRO: arquivo recebido corrompido (hash não confere).");
                return;
            }
            File pasta = new File("downloads_cliente");
            pasta.mkdirs();
            File destino = new File(pasta, nome);
            Files.write(destino.toPath(), arquivo);
            mensagem("SUCESSO: " + nome + " salvo em " + destino.getAbsolutePath());
        } catch (Exception e) {
            mensagem("ERRO no download: " + e.getMessage());
        } finally {
            synchronized (trava) {
                if (downloadId != -1) ultimoDownloadConcluido = downloadId;
                downloadId = -1;
                esperandoDownload = false;
            }
            habilitarTransferencia(true);
        }
    }

    private void receberFragmento(Protocolo.Pacote p) throws Exception {
        synchronized (trava) {
            if (p.idTransferencia == downloadId) {
                int i = p.fragmento;
                if (downloadFragmentos[i] == null) {
                    downloadFragmentos[i] = p.payload;
                    downloadRecebidos++;
                    progresso(downloadRecebidos * 100 / downloadFragmentos.length);
                }
                downloadUltimoPacote = System.currentTimeMillis();
                trava.notifyAll();
            } else if (p.idTransferencia != ultimoDownloadConcluido) {
                return;
            }
        }
        Protocolo.enviar(socket, servidorIp, servidorPorta, Protocolo.ACK,
                p.idTransferencia, p.fragmento, new byte[0]);
    }

    // envia e espera a resposta, retransmite se der timeout
    private Protocolo.Pacote enviarEsperar(byte tipo, int id, int frag, byte[] payload,
                                           Predicate<Protocolo.Pacote> respostaEsperada) throws Exception {
        for (int tentativa = 1; tentativa <= Protocolo.MAX_TENTATIVAS; tentativa++) {
            Protocolo.enviar(socket, servidorIp, servidorPorta, tipo, id, frag, payload);

            long limite = System.currentTimeMillis() + Protocolo.TIMEOUT_MS;
            while (true) {
                long resta = limite - System.currentTimeMillis();
                if (resta <= 0) break;
                Protocolo.Pacote r = respostas.poll(resta, TimeUnit.MILLISECONDS);
                if (r == null) break;
                if (respostaEsperada.test(r)) return r;

            }
        }
        return null;
    }

    private boolean respostaOk(Protocolo.Pacote r) {
        if (r == null) {
            mensagem("ERRO: servidor não respondeu após " + Protocolo.MAX_TENTATIVAS
                    + " tentativas (servidor indisponível / conexão perdida).");
            return false;
        }
        if (r.tipo == Protocolo.ERROR) {
            mensagem("ERRO do servidor: " + r.texto().replace("\n", " - "));
            return false;
        }
        return true;
    }

    // Atualização da tela
    private void atualizarLista(String texto) {
        SwingUtilities.invokeLater(() -> {
            String selecionado = listaArquivos.getSelectedIndex() >= 0
                    ? nomesArquivos.get(listaArquivos.getSelectedIndex()) : null;
            modeloLista.clear();
            nomesArquivos.clear();
            for (String linha : texto.split("\n")) {
                if (linha.isEmpty()) continue;
                String[] c = linha.split("\t");
                nomesArquivos.add(c[0]);
                modeloLista.addElement(c[0] + "   (" + c[1] + " bytes)");
            }
            if (selecionado != null && nomesArquivos.contains(selecionado)) {
                listaArquivos.setSelectedIndex(nomesArquivos.indexOf(selecionado));
            }
        });
    }

    private void escolherArquivo() {
        JFileChooser fc = new JFileChooser();
        if (fc.showOpenDialog(this) == JFileChooser.APPROVE_OPTION) {
            arquivoSelecionado = fc.getSelectedFile();
            arquivoEscolhido.setText(arquivoSelecionado.getName());
        }
    }

    private static final SimpleDateFormat hora = new SimpleDateFormat("HH:mm:ss");

    private void mensagem(String texto) {
        SwingUtilities.invokeLater(() -> {
            mensagens.append("[" + hora.format(new Date()) + "] " + texto + "\n");
            mensagens.setCaretPosition(mensagens.getDocument().getLength());
        });
    }

    private void setStatus(String texto) {
        SwingUtilities.invokeLater(() -> status.setText(texto));
    }

    private void progresso(int valor) {
        SwingUtilities.invokeLater(() -> progresso.setValue(valor));
    }

    private void habilitarTransferencia(boolean sim) {
        if (sim && conectado && !conexaoPerdida) {
            setStatus("Conectado a " + servidorIp.getHostAddress() + ":" + servidorPorta);
        }
        SwingUtilities.invokeLater(() -> {
            botaoUpload.setEnabled(sim && conectado);
            botaoDownload.setEnabled(sim && conectado);
        });
    }

    public static void main(String[] args) {
        SwingUtilities.invokeLater(() -> new ClienteGUI().setVisible(true));
    }
}

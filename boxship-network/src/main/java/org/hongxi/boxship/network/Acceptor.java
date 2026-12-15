package org.hongxi.boxship.network;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 阻塞式 accept 线程，形状对齐官方 {@code kafka.network.Acceptor}：
 * 收到连接后配好 socket 选项，按轮转分配给某个 Processor，再唤醒它。
 */
final class Acceptor extends Thread {

    private static final Logger log = LoggerFactory.getLogger(Acceptor.class);

    /** 官方同样是 50。 */
    private static final int LISTEN_BACKLOG = 50;

    private final ServerSocketChannel serverChannel;
    private final List<Processor> processors;
    private final AtomicInteger nextProcessor = new AtomicInteger();
    private final AtomicInteger connectionIdIndex = new AtomicInteger();
    private volatile boolean running = true;

    Acceptor(ServerSocketChannel serverChannel, List<Processor> processors) {
        super("boxship-acceptor");
        this.serverChannel = serverChannel;
        this.processors = processors;
    }

    static ServerSocketChannel bind(int port) throws IOException {
        ServerSocketChannel channel = ServerSocketChannel.open();
        channel.socket().setReuseAddress(true);
        channel.socket().bind(new InetSocketAddress(port), LISTEN_BACKLOG);
        return channel;
    }

    int port() {
        return serverChannel.socket().getLocalPort();
    }

    @Override
    public void run() {
        log.info("Acceptor listening on port {}", port());
        while (running) {
            try {
                SocketChannel socketChannel = serverChannel.accept();
                if (socketChannel == null) {
                    continue;
                }
                try {
                    configureAcceptedChannel(socketChannel);
                    int index = nextProcessor.getAndUpdate(v -> (v + 1) % processors.size());
                    processors.get(index).accept(connectionId(socketChannel), socketChannel);
                } catch (IOException e) {
                    // 所有权还没交给 Processor，只能自己收拾
                    closeQuietly(socketChannel);
                    throw e;
                }
            } catch (IOException e) {
                if (running) {
                    log.error("Error accepting connection", e);
                }
            }
        }
        log.info("Acceptor stopped");
    }

    private void configureAcceptedChannel(SocketChannel socketChannel) throws IOException {
        socketChannel.configureBlocking(false);
        Socket socket = socketChannel.socket();
        socket.setTcpNoDelay(true);
        socket.setKeepAlive(true);
    }

    /** 连接 id 形如 {@code host:port-index}，index 单调递增，避免同 host:port 复用时撞 id。 */
    private String connectionId(SocketChannel socketChannel) {
        InetSocketAddress remote = (InetSocketAddress) socketChannel.socket().getRemoteSocketAddress();
        String host = remote.getAddress().getHostAddress();
        return host + ":" + remote.getPort() + "-" + connectionIdIndex.getAndIncrement();
    }

    static void closeQuietly(SocketChannel channel) {
        try {
            channel.close();
        } catch (IOException ignored) {
            // 关不掉的连接交给 OS 回收
        }
    }

    void shutdown() {
        running = false;
        try {
            serverChannel.close();
        } catch (IOException e) {
            log.warn("Error closing server channel", e);
        }
        interrupt();
    }
}

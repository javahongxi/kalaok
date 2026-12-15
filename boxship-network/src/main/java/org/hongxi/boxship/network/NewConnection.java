package org.hongxi.boxship.network;

import java.nio.channels.SocketChannel;

/** Acceptor 接受一条连接后交给 Processor 的载体。 */
record NewConnection(String id, SocketChannel channel) {
}

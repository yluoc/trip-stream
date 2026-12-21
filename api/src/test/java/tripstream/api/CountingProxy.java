package tripstream.api;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A TCP proxy that counts what the client sends: each read from the client side is one request
 * burst. Lettuce writes a command, or a script call, in one flush, so for a non-pipelined client
 * the count is the number of round trips.
 */
final class CountingProxy implements AutoCloseable {
  private final ServerSocket server;
  private final AtomicInteger sends = new AtomicInteger();

  CountingProxy(String host, int port) throws IOException {
    server = new ServerSocket(0);
    Thread accept =
        new Thread(
            () -> {
              while (!server.isClosed()) {
                try {
                  Socket client = server.accept();
                  Socket upstream = new Socket(host, port);
                  pump(client.getInputStream(), upstream.getOutputStream(), true);
                  pump(upstream.getInputStream(), client.getOutputStream(), false);
                } catch (IOException e) {
                  return;
                }
              }
            });
    accept.setDaemon(true);
    accept.start();
  }

  int port() {
    return server.getLocalPort();
  }

  int sends() {
    return sends.get();
  }

  void reset() {
    sends.set(0);
  }

  private void pump(InputStream in, OutputStream out, boolean count) {
    Thread t =
        new Thread(
            () -> {
              byte[] buf = new byte[64 * 1024];
              try {
                for (int n; (n = in.read(buf)) > 0; ) {
                  if (count) {
                    sends.incrementAndGet();
                  }
                  out.write(buf, 0, n);
                  out.flush();
                }
              } catch (IOException e) {
                // Either side closed.
              }
            });
    t.setDaemon(true);
    t.start();
  }

  @Override
  public void close() throws IOException {
    server.close();
  }
}

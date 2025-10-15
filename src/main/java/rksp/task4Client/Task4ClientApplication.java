package rksp.task4Client;

import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.core.RSocketConnector;
import io.rsocket.transport.netty.client.TcpClientTransport;
import io.rsocket.transport.netty.server.TcpServerTransport;
import io.rsocket.util.DefaultPayload;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

@SpringBootApplication
public class Task4ClientApplication {

	public static void main(String[] args) {
        RSocket rSocket;
        try {
            rSocket = RSocketConnector.connectWith(TcpClientTransport.create("localhost", 7000))
                    .block();
            System.out.println("Connection successful!");
        } catch (Exception e) {
            System.out.println("Connection failed!");
            System.out.println(e.getMessage());
            return;
        }

        Flux<Payload> outgoingFlux = Flux.just("1", "2", "3", "4", "5")
                .delayElements(Duration.ofSeconds(1))
                .map(DefaultPayload::create)
                .doOnNext(p -> System.out.println("Client send: " + p.getDataUtf8()));

        rSocket.requestChannel(outgoingFlux)
                .map(Payload::getDataUtf8)
                .doOnSubscribe(s -> System.out.println("requestChannel started"))
                .doOnNext(response -> System.out.println("From server: " + response))
                .doOnComplete(() -> System.out.println("requestChannel ended"))
                .doOnError(throwable -> System.out.println("Error: " + throwable.getMessage()))
                .onErrorReturn("0")
                .blockLast();

        rSocket.fireAndForget(DefaultPayload.create("FNF"))
                .doOnSubscribe(s -> System.out.println("FNF sent"))
                .subscribe();

        rSocket.requestResponse(DefaultPayload.create("Request Response"))
                .doOnSubscribe(s -> System.out.println("requestResponse started"))
                .doOnSuccess(p -> System.out.println("requestResponse ended"))
                .subscribe(response -> System.out.println(response.getDataUtf8()));

        rSocket.requestStream(DefaultPayload.create("Request Stream"))
                .map(Payload::getDataUtf8)
                .doOnSubscribe(s -> System.out.println("requestStream started"))
                .doOnComplete(() -> System.out.println("requestStream ended"))
                .doOnNext(response -> System.out.println("From server: " + response))
                .blockLast();

        rSocket.dispose();
        System.out.println("Disposed RSocket");
    }
}

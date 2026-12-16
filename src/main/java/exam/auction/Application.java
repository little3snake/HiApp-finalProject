package exam.auction;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class Application {
    // start spring boot with the selected profile
    public static void main(String[] args) {
        SpringApplication.run(Application.class, args);
    }
}

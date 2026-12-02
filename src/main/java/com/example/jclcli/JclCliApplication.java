// JclCliApplication.java
package com.example.jclcli;

import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

import java.util.List;
import java.util.Scanner;

@SpringBootApplication
public class JclCliApplication {

    public static void main(String[] args) {
        SpringApplication.run(JclCliApplication.class, args);
    }

    @Bean
    @ConditionalOnProperty(name = "tk5.cli.enabled", havingValue = "true")
    CommandLineRunner menuRunner(Tk5JobService jobService) {
        return args -> {
            Scanner scanner = new Scanner(System.in);
            String lastJobName = "CLIJOB1";

            while (true) {
                System.out.println("\n=== MVS TK5 JCL CLI ===");
                System.out.println("1. Create & Submit Job");
                System.out.println("2. Show Job Output");
                System.out.println("3. List All Jobs");
                System.out.println("4. Exit");
                System.out.print("Choose an option: ");

                if (!scanner.hasNextLine()) {
                    break;
                }
                String choice = scanner.nextLine().trim();

                try {
                    switch (choice) {
                        case "1" -> {
                            System.out.print("Enter Job Name (1-8 chars, e.g. CLIJOB1): ");
                            String nameInput = scanner.nextLine();
                            System.out.print("Enter message to print (max 80 chars): ");
                            String msgInput = scanner.nextLine();

                            lastJobName = jobService.createAndSubmitJob(nameInput, msgInput);
                            System.out.println("Submitted job '" + lastJobName
                                    + "' to reader socket. Give JES2 ~1-2s, then select option 2.");
                        }
                        case "2" -> {
                            System.out.print("Enter Job Name [" + lastJobName + "]: ");
                            String lookup = scanner.nextLine().trim();
                            String targetJob = lookup.isEmpty() ? lastJobName : lookup;

                            String output = jobService.fetchLatestJobOutput(targetJob);
                            System.out.println("\n--- OUTPUT FOR " + targetJob.toUpperCase() + " ---");
                            System.out.println(output);
                            System.out.println("--- END OUTPUT ---");
                        }
                        case "3" -> {
                            List<String> jobs = jobService.listAllJobs();
                            System.out.println("\n--- ALL JOBS IN SPOOL ---");
                            jobs.forEach(System.out::println);
                            System.out.println("--- END JOB LIST ---");
                        }
                        case "4" -> {
                            System.out.println("Exiting.");
                            return;
                        }
                        default -> System.out.println("Invalid choice. Enter 1, 2, 3, or 4.");
                    }
                } catch (Exception e) {
                    System.out.println("Error: " + e.getMessage());
                }
            }
        };
    }
}

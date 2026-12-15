// JclCliApplication.java
package com.example.jclcli;

import com.example.jclcli.config.MainframeProperties;
import com.example.jclcli.model.ConsoleCommandResult;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.model.JobSubmissionRequest;
import com.example.jclcli.model.LparHealthStatus;
import com.example.jclcli.service.LparOrchestratorService;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Scanner;

@SpringBootApplication
@EnableConfigurationProperties(MainframeProperties.class)
public class JclCliApplication {

    public static void main(String[] args) {
        SpringApplication.run(JclCliApplication.class, args);
    }

    @Bean
    @ConditionalOnProperty(name = "tk5.cli.enabled", havingValue = "true")
    CommandLineRunner menuRunner(
            LparOrchestratorService orchestrator,
            MainframeProperties props,
            ConfigurableApplicationContext context) {
        return args -> {
            Scanner scanner = new Scanner(System.in);
            String currentLpar = props.getDefaultLpar();
            String lastRef = "CLIJOB1";

            while (true) {
                System.out.println("\n=== MVS TK5 Multi-LPAR Control CLI [Active LPAR: " + currentLpar + "] ===");
                System.out.println("1. List LPARs & Health Status");
                System.out.println("2. Switch Target LPAR");
                System.out.println("3. Submit Message Job (IEBGENER)");
                System.out.println("4. Submit JCL File from Disk");
                System.out.println("5. Check Job Status (by Tracking ID / Job ID / Job Name)");
                System.out.println("6. Show Job Output");
                System.out.println("7. List Jobs on LPAR");
                System.out.println("8. Run MVS/JES2 Console Command (e.g. /$DA or $DJ)");
                System.out.println("9. Exit");
                System.out.print("Choose an option: ");

                if (!scanner.hasNextLine()) {
                    break;
                }
                String choice = scanner.nextLine().trim();

                try {
                    switch (choice) {
                        case "1" -> {
                            List<LparHealthStatus> list = orchestrator.listLparHealth();
                            System.out.println("\n--- LPAR TOPOLOGY & HEALTH ---");
                            for (LparHealthStatus h : list) {
                                System.out.printf("%-8s | LPAR=%-8s | SID=%-4s | mode=%-15s | active=%-15s | %s%n",
                                        h.lparId(), h.lparName(), h.sid(),
                                        h.configuredMode(), h.activeBackend(), h.details());
                            }
                        }
                        case "2" -> {
                            System.out.print("Enter LPAR ID " + props.getLpars().keySet() + ": ");
                            String next = scanner.nextLine().trim();
                            currentLpar = orchestrator.resolveTargetLparId(next);
                            System.out.println("Switched active LPAR to: " + currentLpar);
                        }
                        case "3" -> {
                            System.out.print("Enter Job Name (1-8 chars, e.g. CLIJOB1): ");
                            String nameInput = scanner.nextLine();
                            System.out.print("Enter message to print (max 80 chars): ");
                            String msgInput = scanner.nextLine();
                            System.out.print("Wait for completion? [y/N]: ");
                            boolean wait = scanner.nextLine().trim().equalsIgnoreCase("y");

                            JobStatusResult res = orchestrator.submitJob(
                                    currentLpar,
                                    new JobSubmissionRequest(nameInput, null, null, null, msgInput, wait, null, null));
                            lastRef = res.trackingId() != null ? res.trackingId() : res.jobName();
                            System.out.println("Submitted to LPAR " + currentLpar + " | trackingId=" + lastRef
                                    + " | jobName=" + res.jobName() + " | jobId=" + res.jobId()
                                    + " | state=" + res.state() + " | retcode=" + res.retcode());
                        }
                        case "4" -> {
                            System.out.print("Enter path to .jcl file: ");
                            String filePath = scanner.nextLine().trim();
                            String jclText = Files.readString(Path.of(filePath));
                            System.out.print("Wait for completion? [y/N]: ");
                            boolean wait = scanner.nextLine().trim().equalsIgnoreCase("y");

                            JobStatusResult res = orchestrator.submitJob(
                                    currentLpar,
                                    new JobSubmissionRequest(null, jclText, null, null, null, wait, null, null));
                            lastRef = res.trackingId() != null ? res.trackingId() : res.jobName();
                            System.out.println("Submitted JCL to LPAR " + currentLpar + " | trackingId=" + lastRef
                                    + " | jobName=" + res.jobName() + " | state=" + res.state()
                                    + " | retcode=" + res.retcode());
                        }
                        case "5" -> {
                            System.out.print("Enter Tracking ID, Job ID, or Job Name [" + lastRef + "]: ");
                            String lookup = scanner.nextLine().trim();
                            String target = lookup.isEmpty() ? lastRef : lookup;
                            JobStatusResult status = orchestrator.getJobStatus(currentLpar, target, false);
                            System.out.println("LPAR=" + status.lparId()
                                    + " | backend=" + status.backendUsed()
                                    + " | jobName=" + status.jobName()
                                    + " | jobId=" + status.jobId()
                                    + " | state=" + status.state()
                                    + " | retcode=" + status.retcode()
                                    + " | summary=" + status.summary());
                        }
                        case "6" -> {
                            System.out.print("Enter Tracking ID, Job ID, or Job Name [" + lastRef + "]: ");
                            String lookup = scanner.nextLine().trim();
                            String target = lookup.isEmpty() ? lastRef : lookup;
                            String output = orchestrator.fetchJobOutput(currentLpar, target);
                            System.out.println("\n--- OUTPUT [" + currentLpar + " / " + target + "] ---");
                            System.out.println(output);
                            System.out.println("--- END OUTPUT ---");
                        }
                        case "7" -> {
                            List<JobStatusResult> jobs = orchestrator.listJobs(currentLpar, "*");
                            System.out.println("\n--- JOBS IN LPAR " + currentLpar.toUpperCase() + " ---");
                            if (jobs.isEmpty()) {
                                System.out.println("(none)");
                            } else {
                                for (JobStatusResult j : jobs) {
                                    System.out.printf("%-8s | %-8s | %-10s | %-10s | %s%n",
                                            j.jobId() != null ? j.jobId() : "-",
                                            j.jobName(),
                                            j.state(),
                                            j.retcode() != null ? j.retcode() : "-",
                                            j.summary() != null ? j.summary() : "");
                                }
                            }
                        }
                        case "8" -> {
                            System.out.print("Enter command (e.g. /$DA or /$DJ or D A,L): ");
                            String cmd = scanner.nextLine().trim();
                            ConsoleCommandResult res = orchestrator.executeConsoleCommand(currentLpar, cmd);
                            System.out.println("--- CONSOLE (" + res.backendUsed() + ") ---");
                            System.out.println(res.output());
                        }
                        case "9" -> {
                            System.out.println("Exiting.");
                            int code = SpringApplication.exit(context, () -> 0);
                            System.exit(code);
                        }
                        default -> System.out.println("Invalid choice. Enter 1-9.");
                    }
                } catch (Exception e) {
                    System.out.println("Error: " + e.getMessage());
                }
            }
        };
    }
}

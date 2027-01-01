package com.auditflow.alerting.delivery;

import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.services.ses.SesClient;
import software.amazon.awssdk.services.ses.SesClientBuilder;
import software.amazon.awssdk.services.ses.model.Content;
import software.amazon.awssdk.services.ses.model.SesException;

import java.util.List;
import java.util.regex.Pattern;

/**
 * Mails alerts through Amazon SES. SES in sandbox mode only delivers to
 * verified addresses - a deployment detail, not something this class can
 * paper over.
 */
final class EmailNotifier implements Notifier {

    /**
     * Mail is plain text, but a mail program makes a link of anything that
     * looks like an address on the web. These are the characters that make
     * it look like one.
     */
    private static final Pattern LINKED = Pattern.compile(":(?=//)|(?<=[\\p{L}\\p{N}])\\.(?=\\p{L}{2})");

    private final SesClient ses;
    private final String sender;
    private final Destinations<List<String>> recipients;

    EmailNotifier(SesClient ses, String sender, Destinations<List<String>> recipients) {
        this.ses = ses;
        this.sender = sender;
        this.recipients = recipients;
    }

    /** As patient as we are with Slack. Trying again is the dispatcher's job, which remembers that it did. */
    static SesClientBuilder client() {
        return SesClient.builder()
                .httpClientBuilder(Apache5HttpClient.builder().connectionTimeout(CONNECT_TIMEOUT))
                .overrideConfiguration(settings -> settings
                        .apiCallTimeout(TIMEOUT)
                        .retryStrategy(AwsRetryStrategy.doNotRetry()));
    }

    @Override
    public Outcome send(String customerId, AlertMessage message) {
        List<String> to = recipients.of(customerId).orElse(null);
        if (to == null) {
            return Outcome.NO_DESTINATION;
        }
        String subject = unlinked(message.subject());
        String body = subject + "\n\n" + unlinked(String.join("\n", message.details())) + "\n\n" + message.link() + "\n";
        try {
            ses.sendEmail(mail -> mail
                    .source(sender)
                    .destination(destination -> destination.toAddresses(to))
                    .message(content -> content.subject(utf8(subject)).body(text -> text.text(utf8(body)))));
            return Outcome.SENT;
        } catch (SesException e) {
            // Never log response fields, including a code supplied in a response body.
            String reason = "HTTP " + e.statusCode();
            // A 400 is about this mail. Anything else is about SES or our
            // permission to use it, and both can be put right in time.
            return e.statusCode() == 400 && !e.isThrottlingException() ? Outcome.refused(reason) : Outcome.retry(reason);
        } catch (SdkException e) {
            return Outcome.noAnswer(e.getClass().getSimpleName());
        }
    }

    private static String unlinked(String text) {
        return LINKED.matcher(text).replaceAll("[$0]");
    }

    private static Content utf8(String text) {
        return Content.builder().charset("UTF-8").data(text).build();
    }
}

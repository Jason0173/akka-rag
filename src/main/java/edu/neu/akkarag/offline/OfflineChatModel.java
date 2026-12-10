package edu.neu.akkarag.offline;

import java.util.List;

import edu.neu.akkarag.query.PromptBuilder;
import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.chat.model.Generation;
import org.springframework.ai.chat.prompt.Prompt;

/**
 * A stand-in chat model for running without any LLM: instead of generating an answer it returns the start
 * of the top retrieved sources. It lets the whole pipeline run end to end with no API key and no model server.
 */
public class OfflineChatModel implements ChatModel {

    @Override
    public ChatResponse call(Prompt prompt) {
        String user = prompt.getUserMessage() != null ? prompt.getUserMessage().getText() : prompt.getContents();
        int start = user.indexOf(PromptBuilder.SOURCES_HEADER);
        int end = user.lastIndexOf("Question:");
        String sources = start >= 0 && end > start
                ? user.substring(start + PromptBuilder.SOURCES_HEADER.length(), end).strip()
                : user;
        StringBuilder answer = new StringBuilder(
                "(Offline mode: no language model is configured, so these are the best-matching passages "
                        + "instead of a generated answer.)\n");
        int shown = 0;
        for (String block : sources.split("\n\n(?=\\[\\d+\\])")) {
            if (shown == 3) {
                break;
            }
            String b = block.strip();
            answer.append('\n').append(b.length() > 300 ? b.substring(0, 300) + "..." : b).append('\n');
            shown++;
        }
        return new ChatResponse(List.of(new Generation(new AssistantMessage(answer.toString().strip()))));
    }
}

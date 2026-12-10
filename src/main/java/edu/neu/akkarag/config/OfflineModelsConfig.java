package edu.neu.akkarag.config;

import edu.neu.akkarag.offline.HashingEmbeddingModel;
import edu.neu.akkarag.offline.OfflineChatModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.embedding.EmbeddingModel;

/** Active with the "offline" profile: replaces the real models with local stand-ins (no API key, no Ollama). */
@Configuration
@Profile("offline")
public class OfflineModelsConfig {

    @Bean
    EmbeddingModel offlineEmbeddingModel(@Value("${spring.ai.vectorstore.pgvector.dimensions:768}") int dimensions) {
        return new HashingEmbeddingModel(dimensions);
    }

    @Bean
    ChatModel offlineChatModel() {
        return new OfflineChatModel();
    }
}

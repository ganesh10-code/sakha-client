const axios = require('axios');
const { logger } = require('@librechat/data-schemas');

/**
 * Multi-Stage RAG Pipeline Orchestrator
 * Calls the Vi-Sakha RAG microservice to retrieve context based on user question.
 * Priority: FAQ_DB -> GOLDEN_DB -> LLM_FALLBACK
 *
 * Returns:
 *   bypassLLM: true  — request.js must NOT call client.sendMessage(); use directAnswer instead.
 *   directAnswer     — the final text to show the user (already formatted, ready to display).
 */
const getRagContext = async (question, userId = null, conversationId = null, userName = null) => {
  try {
    logger.debug('[RAG] Starting retrieval for: ' + question.substring(0, 50) + '...');

    const response = await axios.post('http://localhost:3091/api/rag/search', {
      question,
      userId: userId || null,
      userName: userName || null,
      conversationId: conversationId || null,
    }, {
      timeout: 5000,
    });

    const {
      sourceType,
      confidenceScore,
      results,
      retrievalSource,
      normalizedQuery,
      originalQuery,
      ragMatchedQuestion,
      queryLogId,
    } = response.data;

    // ── FAQ_DB — return trusted answer directly, no Gemini call ──────────────
    if (sourceType === 'FAQ_DB') {
      logger.info(`[RAG] FAQ_DB Match found (Score: ${confidenceScore})`);

      const hit = results[0] || {};
      const questionText = hit.question || hit.title || ragMatchedQuestion || '';
      const answerText = hit.answer || hit.content || '';

      const directAnswer = [
        questionText ? `**${questionText}**\n\n` : '',
        answerText,
        '\n\n---\n*Source: Official Vi-Sakha FAQ*',
      ].join('').trim();

      return {
        sourceType,
        confidenceScore,
        retrievalSource,
        normalizedQuery,
        originalQuery,
        ragMatchedQuestion,
        queryLogId,
        matchedQuestion: hit.question || null,
        bypassLLM: true,
        directAnswer,
        promptPrefix: null,
      };
    }

    // ── GOLDEN_DB — return verified answer directly, no Gemini call ───────────
    if (sourceType === 'GOLDEN_DB') {
      logger.info('[RAG] GOLDEN_DB Match found');

      const hit = results[0] || {};
      const answerText = hit.content || hit.answer || '';

      const directAnswer = [
        ragMatchedQuestion ? `**${ragMatchedQuestion}**\n\n` : '',
        answerText,
        '\n\n---\n*Source: Verified Answer*',
      ].join('').trim();

      return {
        sourceType,
        confidenceScore,
        retrievalSource,
        normalizedQuery,
        originalQuery,
        ragMatchedQuestion,
        queryLogId,
        matchedQuestion: hit.question || null,
        bypassLLM: true,
        directAnswer,
        promptPrefix: null,
      };
    }

    // ── LLM_FALLBACK — call Gemini generateContent (non-streaming) ────────────
    logger.debug('[RAG] No local match — calling Gemini generateContent (non-streaming)');
    const geminiAnswer = await callGeminiNonStreaming(question);

    return {
      sourceType: 'LLM_FALLBACK',
      confidenceScore: confidenceScore || 0,
      retrievalSource: response.data.retrievalSource || 'Gemini',
      normalizedQuery: response.data.normalizedQuery,
      originalQuery: response.data.originalQuery,
      queryLogId: response.data.queryLogId,
      ragMatchedQuestion: null,
      matchedQuestion: null,
      bypassLLM: true,
      directAnswer: geminiAnswer,
      promptPrefix: null,
    };

  } catch (error) {
    if (error.code === 'ECONNABORTED' || error.message?.includes('timeout')) {
      logger.warn('[RAG] Pipeline timeout — using Gemini fallback.');
    } else {
      logger.error('[RAG] Pipeline error:', error.message);
    }

    // Best-effort Gemini call even when RAG microservice is unreachable
    const geminiAnswer = await callGeminiNonStreaming(question);

    return {
      sourceType: 'LLM_FALLBACK',
      confidenceScore: 0,
      retrievalSource: 'Gemini',
      normalizedQuery: question,
      originalQuery: question,
      queryLogId: null,
      ragMatchedQuestion: null,
      matchedQuestion: null,
      bypassLLM: true,
      directAnswer: geminiAnswer,
      promptPrefix: null,
    };
  }
};

/**
 * Calls Google Gemini generateContent (non-streaming) and returns text.
 * Never throws — returns a static fallback string on any failure so the
 * user always receives something rather than a blank screen.
 */
async function callGeminiNonStreaming(question) {
  try {
    const { GoogleGenerativeAI } = require('@google/generative-ai');
    const apiKey = process.env.GOOGLE_KEY || process.env.GOOGLE_API_KEY;

    if (!apiKey) {
      logger.warn('[RAG] No GOOGLE_KEY configured — returning static fallback.');
      return "I'm sorry, I don't have a specific answer for that right now. Please reach out to the Vi-Sakha team directly for assistance.";
    }

    const genAI = new GoogleGenerativeAI(apiKey);
    const model = genAI.getGenerativeModel({ model: 'gemini-2.5-flash' });

    const systemPrompt = `You are Sakha, the official AI assistant for Vi-Sakha internship and VicharanaShala.
Answer the user's question directly and concisely.
- Keep the response under 200 words.
- Never start with "As an AI" or "As Sakha".
- If the question is not related to Vi-Sakha internship, answer it helpfully and briefly, then add a short note that you specialize in Vi-Sakha topics.`;

    const result = await model.generateContent([
      { text: systemPrompt },
      { text: `User question: ${question}` },
    ]);

    const text = result?.response?.text?.();
    if (!text) throw new Error('Empty response from Gemini');

    logger.info('[RAG] Gemini generateContent succeeded');
    return text;

  } catch (err) {
    logger.error('[RAG] Gemini generateContent failed:', err.message);
    return "I wasn't able to find a specific answer right now. Please contact the Vi-Sakha support team or check the official VicharanaShala website for more information.";
  }
}

module.exports = { getRagContext };

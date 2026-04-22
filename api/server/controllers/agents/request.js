const { logger } = require('@librechat/data-schemas');
const { Constants, ViolationTypes } = require('librechat-data-provider');
const {
  sendEvent,
  getViolationInfo,
  GenerationJobManager,
  decrementPendingRequest,
  sanitizeFileForTransmit,
  sanitizeMessageForTransmit,
  checkAndIncrementPendingRequest,
} = require('@librechat/api');
const { disposeClient, clientRegistry, requestDataMap } = require('~/server/cleanup');
const { handleAbortError } = require('~/server/middleware');
const { logViolation } = require('~/cache');
const { saveMessage, updateMessage, saveConvo, getConvo } = require('~/models');
const { getRagContext } = require('../../services/RagService');

/**
 * Safely emits an error to the SSE stream without crashing if no listeners are attached.
 * GenerationJobManager.emitError uses EventEmitter internally; if the SSE client hasn't
 * subscribed yet there are no 'error' listeners and Node.js throws ERR_UNHANDLED_ERROR.
 */
function safeEmitError(streamId, message) {
  try {
    GenerationJobManager.emitError(streamId, message);
  } catch (err) {
    // ERR_UNHANDLED_ERROR means no SSE subscriber was listening yet — not fatal.
    logger.warn(`[safeEmitError] Could not emit error to stream ${streamId}: ${err.message}`);
  }
}

function createCloseHandler(abortController) {
  return function (manual) {
    if (!manual) {
      logger.debug('[AgentController] Request closed');
    }
    if (!abortController) {
      return;
    } else if (abortController.signal.aborted) {
      return;
    } else if (abortController.requestCompleted) {
      return;
    }

    abortController.abort();
    logger.debug('[AgentController] Request aborted on close');
  };
}

/**
 * Resumable Agent Controller - Generation runs independently of HTTP connection.
 * Returns streamId immediately, client subscribes separately via SSE.
 */
const ResumableAgentController = async (req, res, next, initializeClient, addTitle) => {
  const {
    text,
    isRegenerate,
    endpointOption,
    conversationId: reqConversationId,
    isContinued = false,
    editedContent = null,
    overrideParentMessageId = null,
    responseMessageId: editedResponseMessageId = null,
  } = req.body;

  let parentMessageId = req.body.parentMessageId || Constants.NO_PARENT;

  const userId = req.user.id;
  let ragResult = { 
    sourceType: 'LLM_FALLBACK', 
    confidenceScore: 0, 
    matchedQuestion: null,
    ragMatchedQuestion: null,
    retrievalSource: 'Gemini',
    normalizedQuery: text,
    originalQuery: text
  };

  const { allowed, pendingRequests, limit } = await checkAndIncrementPendingRequest(userId);
  if (!allowed) {
    const violationInfo = getViolationInfo(pendingRequests, limit);
    await logViolation(req, res, ViolationTypes.CONCURRENT, violationInfo, violationInfo.score);
    return res.status(429).json(violationInfo);
  }

  // Generate conversationId upfront if not provided - streamId === conversationId always
  // Treat "new" as a placeholder that needs a real UUID (frontend may send "new" for new convos)
  const conversationId =
    !reqConversationId || reqConversationId === 'new' ? crypto.randomUUID() : reqConversationId;
  const streamId = conversationId;

  let client = null;

  try {
    const job = await GenerationJobManager.createJob(streamId, userId, conversationId);
    req._resumableStreamId = streamId;

    // Send JSON response IMMEDIATELY so client can connect to SSE stream
    // This is critical: tool loading (MCP OAuth) may emit events that the client needs to receive
    res.json({ streamId, conversationId, status: 'started' });

    // Note: We no longer use res.on('close') to abort since we send JSON immediately.
    // The response closes normally after res.json(), which is not an abort condition.
    // Abort handling is done through GenerationJobManager via the SSE stream connection.

    // Track if partial response was already saved to avoid duplicates
    let partialResponseSaved = false;

    /**
     * Listen for all subscribers leaving to save partial response.
     * This ensures the response is saved to DB even if all clients disconnect
     * while generation continues.
     *
     * Note: The messageId used here falls back to `${userMessage.messageId}_` if the
     * actual response messageId isn't available yet. The final response save will
     * overwrite this with the complete response using the same messageId pattern.
     */
    job.emitter.on('allSubscribersLeft', async (aggregatedContent) => {
      if (partialResponseSaved || !aggregatedContent || aggregatedContent.length === 0) {
        return;
      }

      const resumeState = await GenerationJobManager.getResumeState(streamId);
      if (!resumeState?.userMessage) {
        logger.debug('[ResumableAgentController] No user message to save partial response for');
        return;
      }

      partialResponseSaved = true;
      const responseConversationId = resumeState.conversationId || conversationId;

      try {
        const partialMessage = {
          messageId: resumeState.responseMessageId || `${resumeState.userMessage.messageId}_`,
          conversationId: responseConversationId,
          parentMessageId: resumeState.userMessage.messageId,
          sender: client?.sender ?? 'AI',
          content: aggregatedContent,
          unfinished: true,
          error: false,
          isCreatedByUser: false,
          user: userId,
          endpoint: endpointOption.endpoint,
          model: endpointOption.modelOptions?.model || endpointOption.model_parameters?.model,
          sourceType: ragResult.sourceType,
          confidenceScore: ragResult.confidenceScore,
          matchedQuestion: ragResult.matchedQuestion,
          ragMatchedQuestion: ragResult.ragMatchedQuestion,
          retrievalSource: ragResult.retrievalSource,
          normalizedQuery: ragResult.normalizedQuery,
          originalQuery: ragResult.originalQuery,
          queryLogId: ragResult.queryLogId,
        };

        if (req.body?.agent_id) {
          partialMessage.agent_id = req.body.agent_id;
        }

        await saveMessage(req, partialMessage, {
          context: 'api/server/controllers/agents/request.js - partial response on disconnect',
        });

        logger.debug(
          `[ResumableAgentController] Saved partial response for ${streamId}, content parts: ${aggregatedContent.length}`,
        );
      } catch (error) {
        logger.error('[ResumableAgentController] Error saving partial response:', error);
        // Reset flag so we can try again if subscribers reconnect and leave again
        partialResponseSaved = false;
      }
    });

    /** @type {{ client: TAgentClient; userMCPAuthMap?: Record<string, Record<string, string>> }} */
    let result;
    try {
      result = await initializeClient({
        req,
        res,
        endpointOption,
        // Use the job's abort controller signal - allows abort via GenerationJobManager.abortJob()
        signal: job.abortController.signal,
      });

      if (!result || !result.client) {
        throw new Error('Failed to initialize AI client');
      }
    } catch (initError) {
      logger.error('[ResumableAgentController] Initialization failed:', initError);
      const isNoKey = initError.message?.includes('no_user_key') ||
        (initError.message && JSON.parse(initError.message.startsWith('{') ? initError.message : '{}')?.type === 'no_user_key');
      const errorMessage = isNoKey
        ? 'Missing API Key: Please configure a valid API key for the selected provider.'
        : initError.message || 'Initialization failed';

      // Notify the SSE client of the error via the GenerationJobManager (safe: no-op if no listeners)
      job.resolveReady(); // Ensure any wait ends
      safeEmitError(streamId, errorMessage);
      GenerationJobManager.completeJob(streamId, errorMessage);
      await decrementPendingRequest(userId);
      return;
    }

    if (job.abortController.signal.aborted) {
      GenerationJobManager.completeJob(streamId, 'Request aborted during initialization');
      await decrementPendingRequest(userId);
      return;
    }

    client = result.client;

    if (client) {
      client.sender = 'Sakha';
      GenerationJobManager.updateMetadata(streamId, { sender: client.sender });
    }

    // Store reference to client's contentParts - graph will be set when run is created
    if (client?.contentParts) {
      GenerationJobManager.setContentParts(streamId, client.contentParts);
    }

    let userMessage;

    const getReqData = (data = {}) => {
      if (data.userMessage) {
        userMessage = data.userMessage;
      }
      // conversationId is pre-generated, no need to update from callback
    };

    // (sync mechanism handles late subscribers)
    const startGeneration = async () => {
      try {
        // Short timeout as safety net - promise should already be resolved
        await Promise.race([job.readyPromise, new Promise((resolve) => setTimeout(resolve, 500))]);

        // ── 1. RAG Stage ──────────────────────────────────────────────────────
        try {
          if (typeof text === 'string' && text.length > 0) {
            ragResult = await getRagContext(
              text,
              req?.user?.id || null,
              req?.body?.conversationId || null,
              req?.user?.name || req?.user?.username || 'Anonymous'
            );
          }
        } catch (ragError) {
          logger.error('[RAG] Pipeline error:', ragError);
          // Non-blocking — bypassLLM stays false, fall through to client.sendMessage()
        }

        // ── 2a. BYPASS PATH — FAQ_DB / GOLDEN_DB / non-streaming Gemini ───────
        // When bypassLLM is true, we already have the final answer in
        // ragResult.directAnswer. Skip client.sendMessage() entirely to avoid
        // the [GoogleGenerativeAI Error]: Failed to parse stream crash.
        if (ragResult.bypassLLM && ragResult.directAnswer) {
          logger.info(`[RAG] bypassLLM=true (${ragResult.sourceType}) — building response directly`);

          // Build user message manually
          const userMessageId = crypto.randomUUID();
          const responseMessageId = crypto.randomUUID();
          const isNewConvo = !reqConversationId || reqConversationId === 'new';

          const builtUserMessage = {
            messageId: userMessageId,
            conversationId,
            parentMessageId,
            sender: 'User',
            text,
            isCreatedByUser: true,
            error: false,
            unfinished: false,
            user: userId,
            endpoint: endpointOption.endpoint,
          };

          // Emit 'created' event so the frontend renders the user bubble
          GenerationJobManager.emitChunk(streamId, {
            created: true,
            message: builtUserMessage,
            streamId,
          });

          // Store metadata for resume capability
          GenerationJobManager.updateMetadata(streamId, {
            responseMessageId,
            userMessage: {
              messageId: userMessageId,
              parentMessageId,
              conversationId,
              text,
            },
          });

          // Build response message
          const responseMessage = {
            messageId: responseMessageId,
            conversationId,
            parentMessageId: userMessageId,
            sender: client?.sender || 'Sakha',
            text: ragResult.directAnswer,
            isCreatedByUser: false,
            error: false,
            unfinished: false,
            user: userId,
            endpoint: endpointOption.endpoint,
            model: endpointOption.modelOptions?.model || endpointOption.model_parameters?.model,
            sourceType: ragResult.sourceType,
            confidenceScore: ragResult.confidenceScore,
            matchedQuestion: ragResult.matchedQuestion,
            ragMatchedQuestion: ragResult.ragMatchedQuestion,
            retrievalSource: ragResult.retrievalSource,
            normalizedQuery: ragResult.normalizedQuery,
            originalQuery: ragResult.originalQuery,
            queryLogId: ragResult.queryLogId,
          };

          // Persist user message
          await saveMessage(req, builtUserMessage, {
            context: 'agents/request.js - bypass user message save',
          });

          // Persist response message
          await saveMessage(req, { ...responseMessage }, {
            context: 'agents/request.js - bypass response message save',
          });

          // Attach queryLogId → messageId in the Vi-Sakha microservice
          if (ragResult.queryLogId) {
            const axios = require('axios');
            axios.patch(
              `http://localhost:3091/query-log/${ragResult.queryLogId}/attach-message`,
              { messageId: responseMessageId },
            ).catch(err => logger.warn('[RAG] attach-message failed: ' + err.message));
          }

          // Get or create conversation record
          let convoData = await getConvo(userId, conversationId).catch(() => null);
          if (!convoData) {
            convoData = await saveConvo(req, {
              conversationId,
              title: text.substring(0, 60),
              endpoint: endpointOption.endpoint,
              model: endpointOption.modelOptions?.model || endpointOption.model_parameters?.model,
              user: userId,
            }, { context: 'agents/request.js - bypass saveConvo' }).catch(() => ({}));
          }

          const conversation = { ...convoData };
          conversation.title = conversation.title || text.substring(0, 60) || 'New Chat';

          const finalEvent = {
            final: true,
            conversation,
            title: conversation.title,
            requestMessage: sanitizeMessageForTransmit(builtUserMessage),
            responseMessage: { ...responseMessage },
          };

          GenerationJobManager.emitDone(streamId, finalEvent);
          GenerationJobManager.completeJob(streamId);
          await decrementPendingRequest(userId);

          if (addTitle && parentMessageId === Constants.NO_PARENT && isNewConvo) {
            addTitle(req, { text, response: { ...responseMessage }, client })
              .catch(err => logger.error('[ResumableAgentController] Title gen error', err))
              .finally(() => { if (client) disposeClient(client); });
          } else {
            if (client) disposeClient(client);
          }

          return; // done — no Gemini streaming needed
        }

        // ── 2b. LLM PATH — only reached if bypassLLM is false (safety net) ────
        logger.info('[LLM] bypassLLM=false — calling client.sendMessage()');

        if (ragResult.promptPrefix) {
          endpointOption.promptPrefix =
            (endpointOption.promptPrefix || '') + '\n\n' + ragResult.promptPrefix;
        }

        const onStart = (userMsg, respMsgId, _isNewConvo) => {
          userMessage = userMsg;

          GenerationJobManager.updateMetadata(streamId, {
            responseMessageId: respMsgId,
            userMessage: {
              messageId: userMsg.messageId,
              parentMessageId: userMsg.parentMessageId,
              conversationId: userMsg.conversationId,
              text: userMsg.text,
            },
          });

          GenerationJobManager.emitChunk(streamId, {
            created: true,
            message: userMessage,
            streamId,
          });
        };

        const messageOptions = {
          user: userId,
          onStart,
          getReqData,
          isContinued,
          isRegenerate,
          editedContent,
          conversationId,
          parentMessageId,
          abortController: job.abortController,
          overrideParentMessageId,
          isEdited: !!editedContent,
          userMCPAuthMap: result.userMCPAuthMap,
          responseMessageId: editedResponseMessageId,
          progressOptions: {
            res: {
              write: () => true,
              end: () => {},
              headersSent: false,
              writableEnded: false,
            },
          },
        };

        logger.info('[LLM] Request started');
        const response = await client.sendMessage(text, messageOptions);
        logger.info('[LLM] Stream completed');

        // Attach RAG metadata to response
        response.sourceType = ragResult.sourceType;
        response.confidenceScore = ragResult.confidenceScore;
        response.matchedQuestion = ragResult.matchedQuestion;
        response.ragMatchedQuestion = ragResult.ragMatchedQuestion;
        response.retrievalSource = ragResult.retrievalSource;
        response.normalizedQuery = ragResult.normalizedQuery;
        response.originalQuery = ragResult.originalQuery;
        response.queryLogId = ragResult.queryLogId;

        const messageId = response.messageId;
        const endpoint = endpointOption.endpoint;
        response.endpoint = endpoint;

        const databasePromise = response.databasePromise;
        delete response.databasePromise;

        const { conversation: convoData = {} } = await databasePromise;

        try {
          await updateMessage(req, {
            messageId: response.messageId,
            sourceType: response.sourceType,
            confidenceScore: response.confidenceScore,
            matchedQuestion: response.matchedQuestion,
            ragMatchedQuestion: response.ragMatchedQuestion,
            retrievalSource: response.retrievalSource,
            normalizedQuery: response.normalizedQuery,
            originalQuery: response.originalQuery,
            queryLogId: response.queryLogId,
          }, { context: 'agents/request.js - save RAG fields' });

          if (response.queryLogId) {
            const axios = require('axios');
            await axios.patch(
              `http://localhost:3091/query-log/${response.queryLogId}/attach-message`,
              { messageId: response.messageId },
            ).catch(err => logger.error('Failed to attach messageId to queryLog: ' + err.message));
          }
        } catch (updateErr) {
          logger.error('Failed to update message with RAG metadata', updateErr);
        }

        const conversation = { ...convoData };
        conversation.title =
          conversation && !conversation.title ? null : conversation?.title || 'New Chat';

        if (req.body.files && client.options?.attachments) {
          userMessage.files = [];
          const messageFiles = new Set(req.body.files.map((file) => file.file_id));
          for (const attachment of client.options.attachments) {
            if (messageFiles.has(attachment.file_id)) {
              userMessage.files.push(sanitizeFileForTransmit(attachment));
            }
          }
          delete userMessage.image_urls;
        }

        const wasAbortedBeforeComplete = job.abortController.signal.aborted;
        const isNewConvo = !reqConversationId || reqConversationId === 'new';
        const shouldGenerateTitle =
          addTitle &&
          parentMessageId === Constants.NO_PARENT &&
          isNewConvo &&
          !wasAbortedBeforeComplete;

        if (!client.skipSaveUserMessage && userMessage) {
          await saveMessage(req, userMessage, {
            context: 'api/server/controllers/agents/request.js - resumable user message',
          });
        }

        if (!wasAbortedBeforeComplete) {
          const finalEvent = {
            final: true,
            conversation,
            title: conversation.title,
            requestMessage: sanitizeMessageForTransmit(userMessage),
            responseMessage: { ...response },
          };

          GenerationJobManager.emitDone(streamId, finalEvent);
          GenerationJobManager.completeJob(streamId);
          await decrementPendingRequest(userId);

          if (client.savedMessageIds && !client.savedMessageIds.has(messageId)) {
            await saveMessage(
              req,
              { ...response, user: userId },
              { context: 'api/server/controllers/agents/request.js - resumable response end' },
            );
          }
        } else {
          const finalEvent = {
            final: true,
            conversation,
            title: conversation.title,
            requestMessage: sanitizeMessageForTransmit(userMessage),
            responseMessage: { ...response, error: true },
            error: { message: 'Request was aborted' },
          };
          GenerationJobManager.emitDone(streamId, finalEvent);
          GenerationJobManager.completeJob(streamId, 'Request aborted');
          await decrementPendingRequest(userId);
        }

        if (shouldGenerateTitle) {
          addTitle(req, {
            text,
            response: { ...response },
            client,
          })
            .catch((err) => {
              logger.error('[ResumableAgentController] Error in title generation', err);
            })
            .finally(() => {
              if (client) {
                disposeClient(client);
              }
            });
        } else {
          if (client) {
            disposeClient(client);
          }
        }
      } catch (error) {
        const wasAborted = job.abortController.signal.aborted || error.message?.includes('abort');

        if (wasAborted) {
          logger.debug(`[ResumableAgentController] Generation aborted for ${streamId}`);
        } else {
          logger.error(`[ResumableAgentController] Generation error for ${streamId}:`, error);
          safeEmitError(streamId, error.message || 'Generation failed');
          GenerationJobManager.completeJob(streamId, error.message);
        }

        await decrementPendingRequest(userId);

        if (client) {
          disposeClient(client);
        }

        return;
      }
    };

    // Start generation and handle any unhandled errors
    startGeneration().catch(async (err) => {
      logger.error(
        `[ResumableAgentController] Unhandled error in background generation: ${err.message}`,
      );
      safeEmitError(streamId, err.message);
      GenerationJobManager.completeJob(streamId, err.message);
      await decrementPendingRequest(userId);
    });
  } catch (error) {
    logger.error('[ResumableAgentController] Fatal error:', error);
    if (!res.headersSent) {
      res.status(500).json({ error: error.message || 'Failed to start generation' });
    } else {
      // JSON already sent, emit error to stream so client can receive it (safe: no-op if no listeners)
      safeEmitError(streamId, error.message || 'Failed to start generation');
    }
    GenerationJobManager.completeJob(streamId, error.message);
    await decrementPendingRequest(userId);
    if (client) {
      disposeClient(client);
    }
  }
};

/**
 * Agent Controller - Routes to ResumableAgentController for all requests.
 * The legacy non-resumable path is kept below but no longer used by default.
 */
const AgentController = async (req, res, next, initializeClient, addTitle) => {
  return ResumableAgentController(req, res, next, initializeClient, addTitle);
};

/**
 * Legacy Non-resumable Agent Controller - Uses GenerationJobManager for abort handling.
 * Response is streamed directly to client via res, but abort state is managed centrally.
 * @deprecated Use ResumableAgentController instead
 */
const _LegacyAgentController = async (req, res, next, initializeClient, addTitle) => {
  const {
    text,
    isRegenerate,
    endpointOption,
    conversationId: reqConversationId,
    isContinued = false,
    editedContent = null,
    parentMessageId = null,
    overrideParentMessageId = null,
    responseMessageId: editedResponseMessageId = null,
  } = req.body;

  // Generate conversationId upfront if not provided - streamId === conversationId always
  // Treat "new" as a placeholder that needs a real UUID (frontend may send "new" for new convos)
  const conversationId =
    !reqConversationId || reqConversationId === 'new' ? crypto.randomUUID() : reqConversationId;
  const streamId = conversationId;

  let userMessage;
  let userMessageId;
  let responseMessageId;
  let client = null;
  let cleanupHandlers = [];

  // Match the same logic used for conversationId generation above
  const isNewConvo = !reqConversationId || reqConversationId === 'new';
  const userId = req.user.id;

  // Create handler to avoid capturing the entire parent scope
  let getReqData = (data = {}) => {
    for (let key in data) {
      if (key === 'userMessage') {
        userMessage = data[key];
        userMessageId = data[key].messageId;
      } else if (key === 'responseMessageId') {
        responseMessageId = data[key];
      } else if (key === 'promptTokens') {
        // Update job metadata with prompt tokens for abort handling
        GenerationJobManager.updateMetadata(streamId, { promptTokens: data[key] });
      } else if (key === 'sender') {
        GenerationJobManager.updateMetadata(streamId, { sender: data[key] });
      }
      // conversationId is pre-generated, no need to update from callback
    }
  };

  // Create a function to handle final cleanup
  const performCleanup = async () => {
    logger.debug('[AgentController] Performing cleanup');
    if (Array.isArray(cleanupHandlers)) {
      for (const handler of cleanupHandlers) {
        try {
          if (typeof handler === 'function') {
            handler();
          }
        } catch (e) {
          logger.error('[AgentController] Error in cleanup handler', e);
        }
      }
    }

    // Complete the job in GenerationJobManager
    if (streamId) {
      logger.debug('[AgentController] Completing job in GenerationJobManager');
      await GenerationJobManager.completeJob(streamId);
    }

    // Dispose client properly
    if (client) {
      disposeClient(client);
    }

    // Clear all references
    client = null;
    getReqData = null;
    userMessage = null;
    cleanupHandlers = null;

    // Clear request data map
    if (requestDataMap.has(req)) {
      requestDataMap.delete(req);
    }
    logger.debug('[AgentController] Cleanup completed');
  };

  try {
    let prelimAbortController = new AbortController();
    const prelimCloseHandler = createCloseHandler(prelimAbortController);
    res.on('close', prelimCloseHandler);
    const removePrelimHandler = (manual) => {
      try {
        prelimCloseHandler(manual);
        res.removeListener('close', prelimCloseHandler);
      } catch (e) {
        logger.error('[AgentController] Error removing close listener', e);
      }
    };
    cleanupHandlers.push(removePrelimHandler);

    /** @type {{ client: TAgentClient; userMCPAuthMap?: Record<string, Record<string, string>> }} */
    const result = await initializeClient({
      req,
      res,
      endpointOption,
      signal: prelimAbortController.signal,
    });

    if (prelimAbortController.signal?.aborted) {
      prelimAbortController = null;
      throw new Error('Request was aborted before initialization could complete');
    } else {
      prelimAbortController = null;
      removePrelimHandler(true);
      cleanupHandlers.pop();
    }
    client = result.client;

    // Register client with finalization registry if available
    if (clientRegistry) {
      clientRegistry.register(client, { userId }, client);
    }

    // Store request data in WeakMap keyed by req object
    requestDataMap.set(req, { client });

    // Create job in GenerationJobManager for abort handling
    // streamId === conversationId (pre-generated above)
    const job = await GenerationJobManager.createJob(streamId, userId, conversationId);

    // Store endpoint metadata for abort handling
    GenerationJobManager.updateMetadata(streamId, {
      endpoint: endpointOption.endpoint,
      iconURL: endpointOption.iconURL,
      model: endpointOption.modelOptions?.model || endpointOption.model_parameters?.model,
      sender: client?.sender,
    });

    // Store content parts reference for abort
    if (client?.contentParts) {
      GenerationJobManager.setContentParts(streamId, client.contentParts);
    }

    const closeHandler = createCloseHandler(job.abortController);
    res.on('close', closeHandler);
    cleanupHandlers.push(() => {
      try {
        res.removeListener('close', closeHandler);
      } catch (e) {
        logger.error('[AgentController] Error removing close listener', e);
      }
    });

    /**
     * onStart callback - stores user message and response ID for abort handling
     */
    const onStart = (userMsg, respMsgId, _isNewConvo) => {
      sendEvent(res, { message: userMsg, created: true });
      userMessage = userMsg;
      userMessageId = userMsg.messageId;
      responseMessageId = respMsgId;

      // Store metadata for abort handling (conversationId is pre-generated)
      GenerationJobManager.updateMetadata(streamId, {
        responseMessageId: respMsgId,
        userMessage: {
          messageId: userMsg.messageId,
          parentMessageId: userMsg.parentMessageId,
          conversationId,
          text: userMsg.text,
        },
      });
    };

    const messageOptions = {
      user: userId,
      onStart,
      getReqData,
      isContinued,
      isRegenerate,
      editedContent,
      conversationId,
      parentMessageId,
      abortController: job.abortController,
      overrideParentMessageId,
      isEdited: !!editedContent,
      userMCPAuthMap: result.userMCPAuthMap,
      responseMessageId: editedResponseMessageId,
      progressOptions: {
        res,
      },
    };

    let response = await client.sendMessage(text, messageOptions);

    // Extract what we need and immediately break reference
    const messageId = response.messageId;
    const endpoint = endpointOption.endpoint;
    response.endpoint = endpoint;

    // Store database promise locally
    const databasePromise = response.databasePromise;
    delete response.databasePromise;

    // Resolve database-related data
    const { conversation: convoData = {} } = await databasePromise;
    const conversation = { ...convoData };
    conversation.title =
      conversation && !conversation.title ? null : conversation?.title || 'New Chat';

    // Process files if needed (sanitize to remove large text fields before transmission)
    if (req.body.files && client.options?.attachments) {
      userMessage.files = [];
      const messageFiles = new Set(req.body.files.map((file) => file.file_id));
      for (const attachment of client.options.attachments) {
        if (messageFiles.has(attachment.file_id)) {
          userMessage.files.push(sanitizeFileForTransmit(attachment));
        }
      }
      delete userMessage.image_urls;
    }

    // Only send if not aborted
    if (!job.abortController.signal.aborted) {
      // Create a new response object with minimal copies
      const finalResponse = { ...response };

      sendEvent(res, {
        final: true,
        conversation,
        title: conversation.title,
        requestMessage: sanitizeMessageForTransmit(userMessage),
        responseMessage: finalResponse,
      });
      res.end();

      // Save the message if needed
      if (client.savedMessageIds && !client.savedMessageIds.has(messageId)) {
        await saveMessage(
          req,
          { ...finalResponse, user: userId },
          { context: 'api/server/controllers/agents/request.js - response end' },
        );
      }
    }
    // Edge case: sendMessage completed but abort happened during sendCompletion
    // We need to ensure a final event is sent
    else if (!res.headersSent && !res.finished) {
      logger.debug(
        '[AgentController] Handling edge case: `sendMessage` completed but aborted during `sendCompletion`',
      );

      const finalResponse = { ...response };
      finalResponse.error = true;

      sendEvent(res, {
        final: true,
        conversation,
        title: conversation.title,
        requestMessage: sanitizeMessageForTransmit(userMessage),
        responseMessage: finalResponse,
        error: { message: 'Request was aborted during completion' },
      });
      res.end();
    }

    // Save user message if needed
    if (!client.skipSaveUserMessage) {
      await saveMessage(req, userMessage, {
        context: "api/server/controllers/agents/request.js - don't skip saving user message",
      });
    }

    // Add title if needed - extract minimal data
    if (addTitle && parentMessageId === Constants.NO_PARENT && isNewConvo) {
      addTitle(req, {
        text,
        response: { ...response },
        client,
      })
        .then(() => {
          logger.debug('[AgentController] Title generation started');
        })
        .catch((err) => {
          logger.error('[AgentController] Error in title generation', err);
        })
        .finally(() => {
          logger.debug('[AgentController] Title generation completed');
          performCleanup();
        });
    } else {
      performCleanup();
    }
  } catch (error) {
    // Handle error without capturing much scope
    handleAbortError(res, req, error, {
      conversationId,
      sender: client?.sender,
      messageId: responseMessageId,
      parentMessageId: overrideParentMessageId ?? userMessageId ?? parentMessageId,
      userMessageId,
    })
      .catch((err) => {
        logger.error('[api/server/controllers/agents/request] Error in `handleAbortError`', err);
      })
      .finally(() => {
        performCleanup();
      });
  }
};

module.exports = AgentController;

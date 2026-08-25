/**
 * remote-adapter.js
 * ------------------------------------------------------------------
 * LEVIATHAN OS — Phase 2 : Service Bus / Distribution & Réseau
 *
 * Adaptateur distant branché sur `service-bus.js` via son API
 * `attachRemoteAdapter(adapter)`. Utilise Supabase Realtime (canal
 * broadcast) comme transport distribué — aucune simulation de
 * connexion, aucun état fictif : tout statut reflète l'état réel
 * du canal Supabase (`SUBSCRIBED`, `CLOSED`, `CHANNEL_ERROR`, etc.).
 *
 * HYPOTHÈSES D'INTÉGRATION (à ajuster selon le vrai service-bus.js) :
 *   - service-bus.js expose : serviceBus.attachRemoteAdapter(adapter)
 *   - un "adapter" doit implémenter : connect(), disconnect(),
 *     send(envelope), onMessage(handler), getStatus()
 *   - les messages suivent le format de message-contract.js : une
 *     enveloppe { id, correlationId, type, payload, timestamp, source }
 *
 * Si ces signatures diffèrent dans ton service-bus.js réel,
 * ajuste uniquement la section "GLUE" en bas du fichier.
 * ------------------------------------------------------------------
 */

/**
 * @typedef {Object} MessageEnvelope
 * @property {string} id            - identifiant unique du message
 * @property {string} correlationId - pour le suivi RPC / requête-réponse
 * @property {string} type          - type logique du message
 * @property {Object} payload       - contenu métier
 * @property {number} timestamp     - Date.now() au moment de l'émission
 * @property {string} source        - identifiant du nœud émetteur
 */

const ADAPTER_STATE = Object.freeze({
  IDLE: 'IDLE',
  CONNECTING: 'CONNECTING',
  CONNECTED: 'CONNECTED',
  DISCONNECTED: 'DISCONNECTED',
  ERROR: 'ERROR',
});

/**
 * Crée un adaptateur distant Supabase Realtime.
 *
 * @param {import('@supabase/supabase-js').SupabaseClient} supabaseClient
 * @param {Object} options
 * @param {string} options.channelName   - nom du canal Realtime (ex: 'leviathan-service-bus')
 * @param {string} options.nodeId        - identifiant de ce nœud (pour `source`)
 * @param {number} [options.maxRetries=5]
 * @param {number} [options.baseRetryDelayMs=1000]
 */
export function createRemoteAdapter(supabaseClient, options) {
  const {
    channelName,
    nodeId,
    maxRetries = 5,
    baseRetryDelayMs = 1000,
  } = options;

  if (!supabaseClient) {
    throw new Error('[remote-adapter] supabaseClient requis — aucune donnée simulée.');
  }
  if (!channelName || !nodeId) {
    throw new Error('[remote-adapter] channelName et nodeId sont requis.');
  }

  let channel = null;
  let state = ADAPTER_STATE.IDLE;
  let retryCount = 0;
  let retryTimer = null;
  const messageHandlers = new Set();
  const statusHandlers = new Set();

  function setState(next) {
    state = next;
    for (const handler of statusHandlers) {
      try {
        handler(getStatus());
      } catch (err) {
        console.error('[remote-adapter] erreur dans un statusHandler:', err);
      }
    }
  }

  function getStatus() {
    // Reflète l'état réel de la connexion — pas de valeur inventée.
    return {
      state,
      channelName,
      nodeId,
      retryCount,
      connected: state === ADAPTER_STATE.CONNECTED,
    };
  }

  function scheduleReconnect() {
    if (retryCount >= maxRetries) {
      setState(ADAPTER_STATE.ERROR);
      console.error(`[remote-adapter] échec après ${maxRetries} tentatives sur "${channelName}".`);
      return;
    }
    const delay = baseRetryDelayMs * Math.pow(2, retryCount); // backoff exponentiel réel
    retryCount += 1;
    retryTimer = setTimeout(() => connect(), delay);
  }

  function connect() {
    if (state === ADAPTER_STATE.CONNECTED || state === ADAPTER_STATE.CONNECTING) return;
    setState(ADAPTER_STATE.CONNECTING);

    channel = supabaseClient.channel(channelName, {
      config: { broadcast: { self: false, ack: true } },
    });

    channel.on('broadcast', { event: 'bus-message' }, ({ payload }) => {
      const envelope = /** @type {MessageEnvelope} */ (payload);
      for (const handler of messageHandlers) {
        try {
          handler(envelope);
        } catch (err) {
          console.error('[remote-adapter] erreur dans un messageHandler:', err);
        }
      }
    });

    channel.subscribe((status) => {
      // `status` vient directement de Supabase Realtime — état réel du canal.
      if (status === 'SUBSCRIBED') {
        retryCount = 0;
        setState(ADAPTER_STATE.CONNECTED);
      } else if (status === 'CHANNEL_ERROR' || status === 'TIMED_OUT') {
        setState(ADAPTER_STATE.ERROR);
        scheduleReconnect();
      } else if (status === 'CLOSED') {
        setState(ADAPTER_STATE.DISCONNECTED);
      }
    });
  }

  function disconnect() {
    if (retryTimer) clearTimeout(retryTimer);
    if (channel) {
      supabaseClient.removeChannel(channel);
      channel = null;
    }
    setState(ADAPTER_STATE.DISCONNECTED);
  }

  /**
   * @param {MessageEnvelope} envelope
   */
  async function send(envelope) {
    if (state !== ADAPTER_STATE.CONNECTED || !channel) {
      throw new Error('[remote-adapter] envoi impossible — canal non connecté (aucun envoi simulé).');
    }
    const enrichedEnvelope = {
      ...envelope,
      source: envelope.source || nodeId,
      timestamp: envelope.timestamp || Date.now(),
    };
    const result = await channel.send({
      type: 'broadcast',
      event: 'bus-message',
      payload: enrichedEnvelope,
    });
    if (result !== 'ok') {
      throw new Error(`[remote-adapter] échec d'envoi (statut Supabase: ${result})`);
    }
    return enrichedEnvelope;
  }

  function onMessage(handler) {
    messageHandlers.add(handler);
    return () => messageHandlers.delete(handler);
  }

  function onStatusChange(handler) {
    statusHandlers.add(handler);
    return () => statusHandlers.delete(handler);
  }

  return {
    connect,
    disconnect,
    send,
    onMessage,
    onStatusChange,
    getStatus,
  };
}

/* ------------------------------------------------------------------
 * GLUE — branchement sur service-bus.js
 * Ajuste cette section si l'API réelle de service-bus.js diffère.
 * ------------------------------------------------------------------ */
export function attachToServiceBus(serviceBus, supabaseClient, options) {
  const adapter = createRemoteAdapter(supabaseClient, options);
  serviceBus.attachRemoteAdapter(adapter);
  adapter.connect();
  return adapter;
}

export { ADAPTER_STATE };

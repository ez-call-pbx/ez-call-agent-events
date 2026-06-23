const Bull = require('bull');
const { createClient } = require('redis');
const PHPUnserialize = require('php-unserialize');

const log = require('./helpers/logger');
const Cache = require('./libs/Cache');
const redisConfig = require('./config/redis');
const EventController = require('./controllers/EventController');

/**
 * App Configuration start
 */

// Função de estratégia de reconexão
function reconnectStrategy(retries) {
  log.warn(`Tentativa de reconexão #${retries}...`);
  // Tempo de espera entre reconexões (em milissegundos)
  const delay = Math.min(retries * 1000, 300000); // Incrementa o tempo de espera até um máximo de 5 minutos (300000 ms)
  return delay;
}

/**
 * Retorna Agentes Logados
 */
async function getLoggedEventsFromCache() {
  return await Cache.dataKeys('app:Event:Agent:login:*');
}

/**
 * Carregar Agentes Pausados
 */
async function getPausedEventsFromCache() {
  return await Cache.dataKeys('app:Event:Agent:pause:*');
}

/**
 * Retorna o login do agente
 * @param {string} extension
 * @returns
 */
async function getAgentLoginFromCache(extension) {
  return await Cache.get(`app:Event:Agent:login:${extension}`);
}

async function getAgentPauseFromCache(extension) {
  return await Cache.get(`app:Event:Agent:pause:${extension}`);
}

class Server {
  constructor() {
    this.setupGracefulShutdown();
    this.eventStatus = new Map();
  }

  /**
   * Inicia um evento de login
   * @param {object} event
   * @returns void
   */
  startAgentLogin(event) {
    this.addEventController(event)
      .then((eventStatus) => {
        log.info('Agente logado: ', eventStatus);
      })
      .catch((error) => {
        log.error('Erro ao iniciar login do agente:', error);
      });
  }

  /**
   * Inicia um evento de pausa
   * @param {object} event
   * @returns void
   */
  startAgentEvent(event) {
    //adiciona evento ao EventController se apenas nao for validado
    this.addEventController(event)
      .then((eventStatus) => {
        log.info('Agente pausado: ', eventStatus);
      })
      .catch((error) => {
        log.error('Erro ao iniciar evento do agente:', error);
      });
  }

  /**
   * Conecta ao Redis e configura as filas
   * @returns {Promise<void>}
   */
  async connectServices() {
    try {
      await this.setupRedisQueues();
      await this.loadInitialState();
      log.debug('Serviços conectados');
    } catch (err) {
      log.error('Erro ao conectar serviços: ', err);
      // Este erro pode ser crítico para a inicialização do sistema
      throw err;
    }
  }

  /**
   * Configura as filas do Redis
   * @returns {Promise<void>}
   */
  async setupRedisQueues() {
    this.notificacaoQueue = new Bull('notificacaoQueue', {
      redis: {
        host: redisConfig.host,
        username: redisConfig.username,
        password: redisConfig.password,
        port: redisConfig.port,
      },
    });

    await this.setupQueueProcessor();
  }

  /**
   * Configura o processador da fila de notificações
   */
  async setupQueueProcessor() {
    try {
      await this.notificacaoQueue.empty();
      this.notificacaoQueue.process(async (job) => {
        try {
          const { extension, status } = job.data;

          log.debug('Processando notificação [', extension, '] [', status, ']');

          if (status === 'LOCKED_REPEAT') {
            await this.enviarNotificacao(extension, 'LOCKED');
          } else {
            await this.enviarNotificacao(extension, status);

            if (status === 'LOCKED') {
              await this.agendarNotificacaoLockedRepetitiva(extension);
            }
          }
        } catch (error) {
          log.error(`Erro ao processar job para ${job.data.extension}: ${error.message}`);
          // Não relança o erro para evitar quebrar o processador da fila
        }
      });
    } catch (error) {
      log.error(`Erro ao configurar processador da fila: ${error.message}`);
      // Pode ser importante relançar este erro pois é crítico para a inicialização
      throw error;
    }
  }

  /**
   * Carrega o estado inicial dos agentes logados e pausados
   * @returns {Promise<void>}
   */
  async loadInitialState() {
    try {
      const [logins, pauses] = await Promise.all([getLoggedEventsFromCache(), getPausedEventsFromCache()]);

      const loginPromises = logins.map((login) => this.startAgentLogin(login));

      const pausePromises = pauses.map((pause) => this.startAgentEvent(pause));

      await Promise.all([...loginPromises, ...pausePromises]);
      log.debug('Agentes logados e pausados carregados');
    } catch (error) {
      log.error('Erro ao carregar estado inicial:', error);
      throw error; // Erro crítico de inicialização
    }
  }

  /**
   * Adiciona o EventController da extensão
   * @param {object} event
   * @returns
   */
  async addEventController(event, isUpdate = false) {
    const { extension, alias, validated } = event;
    try {
      //remove a verificacao de evento para o ramal caso exista;
      this.removeEventController(extension);
      log.debug((isUpdate ? 'Atualiza' : 'Adiciona') + ` evento [${alias}] para [${extension}]`);

      const agentEvent = new EventController(event);
      const eventStatus = await agentEvent.getEventStatus();
      this.eventStatus.set(extension, agentEvent);

      //so agenda se o evento for valido
      if (validated) {
        return eventStatus;
      }

      await this.agendarNotificacoes(eventStatus);
      log.debug('Notificações agendadas para: ', extension);
      return eventStatus;
    } catch (error) {
      // Se for um erro de "Pausa não encontrada" durante login, podemos prosseguir normalmente
      if (error.message === 'Pausa não encontrada' && !isUpdate) {
        const agentEvent = new EventController(event);
        this.eventStatus.set(extension, agentEvent);
        return { extension, status: 'ABERTO' };
      }
      // throw error;
      log.error('Erro ao adicionar evento: ', error.message || error || 'Erro desconhecido');
    }
  }

  /**
   * Atualiza o EventController da extensão
   * @param {object} event
   * @returns {Promise<object>}
   */
  async updateEventController(event) {
    if (!event?.extension) {
      log.warn('Tentativa de atualizar evento sem extensão válida');
      return;
    }
    log.debug('Atualiza evento para: ', event.extension);
    return this.addEventController(event, true);
  }

  /**
   * Remove o EventController da extensão
   * @param {string} extension
   * @returns
   */
  removeEventController(extension) {
    if (this.eventStatus.has(extension)) {
      log.debug('Remove status do evento para: ', extension);
      this.eventStatus.delete(extension);
    }
  }

  /**
   * Remove todas as notificações agendadas para a extensão.
   * @param {string} extension - Identificador do ramal.
   */
  async removerTodasNotificacoesDoRamal(extension) {
    await this.removerNotificacaoLate(extension);
    await this.removerNotificacaoLock(extension);
    await this.removerNotificacaoLockedRepetitiva(extension);
  }

  /**
   * Envia uma mensagem para o cliente.
   * @param {*} client
   * @param {*} message
   * @returns {Promise<object>} Mensagem enviada
   */
  sendMessage(client, message) {
    try {
      return new Promise((resolve, reject) => {
        if (!client?.send) {
          reject(new Error('Cliente WebSocket inválido'));
          return;
        }

        client.send(JSON.stringify(message), (err) => {
          if (err) {
            log.error('Erro ao enviar mensagem para cliente WebSocket:', err);
            reject(err);
            return;
          }
          resolve(message);
        });
      });
    } catch (error) {
      log.error('Erro ao processar envio de mensagem:', error);
      throw error;
    }
  }

  /**
   * Envia uma mensagem para o cliente ao se conectar.
   * @param {*} client
   */
  onClientConnect(client) {
    try {
      this.eventStatus.forEach((eventController) => {
        eventController
          .getEventStatus()
          .then((eventStatus) => {
            const message = {
              subject: 'event-status',
              content: eventStatus,
            };
            client.send(JSON.stringify(message));
          })
          .catch((err) => {
            log.error(`Erro ao enviar status do evento: ${err.message}`);
          });
      });
    } catch (error) {
      log.error(`Erro ao processar conexão do cliente: ${error.message}`);
    }
  }

  /**
   * Envia a notificação via WebSocket para o ramal especificado.
   * @param {string} extension - Identificador do ramal.
   * @returns {<Promise>}
   */
  async enviarNotificacao(extension) {
    if (!this.eventStatus.has(extension)) {
      log.warn(`Tentativa de enviar notificação para extensão inexistente: ${extension}`);
      // Remove todas as notificações pendentes para esta extensão
      await this.removerTodasNotificacoesDoRamal(extension);
      return; // Retorna silenciosamente ao invés de lançar erro
    }

    const eventInstance = this.eventStatus.get(extension);
    const eventStatus = await eventInstance.getEventStatus();
    return publishEventStatus(eventStatus);
  }

  /**
   * Agenda as notificações de LATE e LOCKED com base no estado atual da pausa.
   * @param {object} pausa - Objeto contendo os dados da pausa.
   */
  async agendarNotificacoes(pausa) {
    const extension = pausa.extension;
    const status = pausa.status;

    // Remover agendamentos existentes
    await this.removerTodasNotificacoesDoRamal(extension);

    const eventTimeMs = pausa.eventTime * 1000; // Tempo total no evento em ms
    const eventLateMs = pausa.eventLate * 1000; // Tempo para LATE em ms
    const eventLimitMs = pausa.eventLimit * 1000; // Tempo para LOCKED em ms

    // Cálculo dos delays
    const lateDelay = eventLateMs - eventTimeMs;
    const lockDelay = eventLimitMs - eventTimeMs;

    // Garantir que os delays não sejam negativos
    const adjustedLateDelay = lateDelay > 0 ? lateDelay : 0;
    const adjustedLockDelay = lockDelay > 0 ? lockDelay : 0;

    if (status === 'ABERTO') {
      // Agendar notificação de LATE
      if (lateDelay >= 0) {
        log.debug(`Agendando notificação de [LATE] para a extension ${extension} em ${adjustedLateDelay}ms.`);
        await this.notificacaoQueue.add(
          { extension, status: 'LATE' },
          {
            delay: adjustedLateDelay,
            jobId: `late_${extension}`,
            removeOnComplete: true,
            removeOnFail: true,
          }
        );
      } else {
        log.debug(`A extension ${extension} já está em LATE ou LOCKED.`);
      }

      // Agendar notificação de LOCKED
      if (lockDelay >= 0) {
        log.debug(`Agendando notificação de [LOCKED] para a extension ${extension} em ${adjustedLockDelay}ms.`);
        await this.notificacaoQueue.add(
          { extension, status: 'LOCKED' },
          {
            delay: adjustedLockDelay,
            jobId: `lock_${extension}`,
            removeOnComplete: true,
            removeOnFail: true,
          }
        );
      } else {
        // Já passou do tempo de LOCKED, enviar notificação imediatamente
        await this.enviarNotificacao(extension, 'LOCKED');
        await this.agendarNotificacaoLockedRepetitiva(extension);
      }
    } else if (status === 'LATE') {
      // Agendar notificação de LOCKED
      if (lockDelay >= 0) {
        log.debug(`Agendando notificação de [LOCKED] para a extension [${extension}] em ${adjustedLockDelay}ms.`);
        await this.notificacaoQueue.add(
          { extension, status: 'LOCKED' },
          {
            delay: adjustedLockDelay,
            jobId: `lock_${extension}`,
            removeOnComplete: true,
            removeOnFail: true,
          }
        );
      } else {
        // Já passou do tempo de LOCKED, enviar notificação imediatamente
        await this.enviarNotificacao(extension, 'LOCKED');
        await this.agendarNotificacaoLockedRepetitiva(extension);
      }
    } else if (status === 'LOCKED') {
      // Iniciar notificações de LOCKED repetitivas imediatamente
      await this.agendarNotificacaoLockedRepetitiva(extension);
    }
  }

  /**
   * Agenda notificações de LOCKED a cada 30 segundos.
   * @param {string} extension - Identificador da extension.
   */
  async agendarNotificacaoLockedRepetitiva(extension) {
    // Verificar se já existe um job repetitivo
    const existingJobs = await this.notificacaoQueue.getRepeatableJobs();
    const jobExists = existingJobs.some((job) => job.id === `locked_repeat_${extension}`);
    log.debug(`Agendando notificação de [LOCKED_REPEAT] para a extension [${extension}].`);

    try {
      await this.notificacaoQueue.add(
        { extension, status: 'LOCKED_REPEAT' },
        {
          jobId: `locked_repeat_${extension}`,
          repeat: {
            every: 30000, // A cada 30 segundos
            immediately: true,
          },
          removeOnComplete: true,
          removeOnFail: true,
        }
      );
    } catch (error) {
      log.error(`Erro ao agendar notificação de [LOCKED_REPEAT]: ${error.message}`);
    }
  }

  /**
   * Remove a notificação agendada de LATE para a extension.
   * @param {string} extension - Identificador da extension.
   */
  async removerNotificacaoLate(extension) {
    if (!(await this.notificacaoQueue.getJob(`late_${extension}`))) {
      return;
    }
    log.debug('Remover notificação [LATE]: ', extension);
    await this.notificacaoQueue.removeJobs(`late_${extension}`);
  }

  /**
   * Remove a notificação agendada de LOCKED para a extension.
   * @param {string} extension - Identificador da extension.
   */
  async removerNotificacaoLock(extension) {
    //verifica se existe um job agendado para a extension:
    if (!(await this.notificacaoQueue.getJob(`lock_${extension}`))) {
      return;
    }
    log.debug('Remover notificação [LOCKED]: ', extension);
    await this.notificacaoQueue.removeJobs(`lock_${extension}`);
  }

  /**
   * Remove a notificação repetitiva de LOCKED para a extension.
   * @param {string} extension - Identificador da extension.
   */
  async removerNotificacaoLockedRepetitiva(extension) {
    const repeatableJobs = await this.notificacaoQueue.getRepeatableJobs();
    if (!repeatableJobs) {
      return;
    }

    log.debug('Remover notificação [LOCKED_REPEAT]: ', extension);
    try {
      for (const job of repeatableJobs) {
        if (job.id === `locked_repeat_${extension}`) {
          await this.notificacaoQueue.removeRepeatableByKey(job.key);
          log.debug('Removido notificacao [LOCKED_REPEAT] ', job.key, ' para: ', extension);
          break;
        }
      }
    } catch (error) {
      log.error(`Erro ao remover notificação [LOCKED_REPEAT]: ${error.message}`);
    }
  }

  /**
   * Autentica o cliente com base no token da página
   * @param {string} pageToken
   * @returns {Promise<object>} Dados de autenticação do usuário
   */
  async authenticate(pageToken) {
    try {
      if (!pageToken) {
        throw new Error('Token da página não fornecido');
      }

      const sessionKey = `sessions:${pageToken}`;
      const session = await Cache.getRaw(sessionKey);

      if (!session) {
        throw new Error('Sessão não encontrada ou expirada');
      }

      let sessionData;
      try {
        sessionData = PHPUnserialize.unserializeSession(session);
      } catch (error) {
        throw new Error(`Erro ao desserializar a sessão: ${error.message}`);
      }

      const auth = sessionData?.auth;
      if (!auth) {
        throw new Error('Dados de autenticação não encontrados na sessão');
      }

      const role = auth.role;
      if (role === 'AGENT') {
        throw new Error('Acesso negado para agentes');
      }

      return auth;
    } catch (error) {
      log.error('Erro de autenticação:', error);
      throw error; // Relança o erro pois é crítico para a segurança
    }
  }

  /**
   * Configura o encerramento gracioso do servidor
   */
  setupGracefulShutdown() {
    const shutdown = async () => {
      try {
        log.debug('Iniciando encerramento gracioso...');

        // Parar de aceitar novas conexões/jobs
        if (this.notificacaoQueue) {
          await this.notificacaoQueue.pause(true);
        }

        // Limpar recursos
        if (redisClient?.disconnect) {
          await redisClient.disconnect();
        }

        log.debug('Encerramento gracioso concluído');
        process.exit(0);
      } catch (error) {
        log.error('Erro durante encerramento gracioso:', error);
        process.exit(1);
      } finally {
        // Força encerramento após timeout
        setTimeout(() => {
          log.error('Forçando encerramento após timeout');
          process.exit(1);
        }, 10000);
      }
    };

    process.on('SIGTERM', shutdown);
    process.on('SIGINT', shutdown);
    process.on('uncaughtException', (err) => {
      log.error('Exceção não capturada:', err);
      shutdown();
    });
    process.on('unhandledRejection', (reason, promise) => {
      log.error('Promessa rejeitada não tratada:', reason);
      shutdown();
    });
  }

  /**
   * Extrai o token da página a partir dos cookies
   * @param {string} cookie
   * @returns {string|null} Token da página ou null
   */
  getPageToken(cookie) {
    if (!cookie) return null;
    const ezcallCookie = cookie.split(';').find((c) => c.trim().startsWith('EZCALL='));
    const pageToken = ezcallCookie ? ezcallCookie.split('=')[1] : null;
    return pageToken;
  }
}

const redisClient = createClient({
  username: redisConfig.username,
  password: redisConfig.password,
  socket: {
    host: redisConfig.host,
    port: redisConfig.port,
    reconnectStrategy,
  },
});

redisClient
  .connect()
  .then(async () => {
    await subscriber.connect();
    log.debug('Redis conectado');
    await server.connectServices();
  })
  .catch((err) => {
    log.error('Erro ao conectar no Redis: ', err);
  });

const subscriber = redisClient.duplicate();
subscriber.on('error', (err) => {
  log.error('Erro subscriber: ', err.message);
});

// subscriber.subscribe('call-status', (message, channel) => {
//   const data = JSON.parse(message);
//   const { subject, content } = data;
//   log.debug('Call Status: ', channel, subject, content);
// });

//escuta os eventos enviados pelos agentes
subscriber
  .subscribe('agent-event', (event) => {
    const data = JSON.parse(event);
    const { subject, content } = data;

    log.debug('Agent event: ', subject, content);

    switch (subject) {
      case 'unlock-request':
        //nao faz nada. O Server Controller WS ja trata este evento
        break;
      case 'agent-login':
        //content: objeto
        //verifica se um EventController para esta extensão já existe, se não, cria um novo;
        //se existir, atualiza os dados do login.
        server.addEventController(content).then(publishEventStatus);

        break;

      case 'agent-pause':
        //content: objeto
        //verifica se um EventController para esta extensão já existe, se não, cria um novo;
        //se existir, atualiza os dados da pausa.
        server.updateEventController(content).then(publishEventStatus);
        break;

      case 'agent-login-locked':
        //content: objeto
        //inicia a verificacao do login bloqueado
        //verifica se um EventController para esta extensão já existe, se não, cria um novo;
        //se existir, atualiza os dados do login.
        server.updateEventController(content).then(publishEventStatus);
        break;

      case 'agent-pause-locked':
        //content: objeto
        //bloqueia uma pausa
        //verifica se um EventController para esta extensão já existe, se não, cria um novo;
        server.updateEventController(content).then(publishEventStatus);
        break;

      case 'agent-logout':
        //content: ramal
        server.removerTodasNotificacoesDoRamal(content);
        server.removeEventController(content);
        break;
      case 'agent-unpause':
      case 'agent-pause-unlocked':
        //content: ramal
        getAgentPauseFromCache(content).then((event) => {
          if (event) {
            server.updateEventController(event).then(publishEventStatus);
          }
        });

        server.removerTodasNotificacoesDoRamal(content);
        server.removeEventController(content);

        break;
      case 'agent-login-unlocked':
        //content: ramal
        getAgentLoginFromCache(content).then((event) => {
          if (event) {
            server.updateEventController(event).then(publishEventStatus);
          }
        });

        server.removerTodasNotificacoesDoRamal(content);
        server.removeEventController(content);

        break;
      default:
        log.warn(`Comando desconhecido: ${subject}`);
        break;
    }
  })
  .then(() => {
    log.debug('Subscribed to agent-event');
  });

/**
 * Publica o status do evento
 * @param {object} content
 * @returns {void}
 */
const publishEventStatus = (content) => {
  content._from = 'agent-events';

  const message = {
    subject: 'event-update',
    content,
  };

  redisClient
    .publish('event-status', JSON.stringify(message))
    .then(() => {
      log.debug('Publicado evento: ', message);
    })
    .catch((err) => {
      log.error('Erro ao publicar evento: ', err);
    });
};

const server = new Server();
module.exports = server.server;

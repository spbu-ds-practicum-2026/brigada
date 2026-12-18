// HTTP-контракт MiniFeed. Этот модуль не зависит от разметки и оформления.
export class ApiError extends Error {
  constructor(message, status = 0, body = null) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.body = body;
  }
}

const messages = {
  username_taken: 'Это имя пользователя уже занято.',
  invalid_credentials: 'Проверьте имя пользователя и пароль.',
  login_required: 'Для этого действия нужно войти.',
  invalid_or_expired_session: 'Сессия истекла. Войдите снова.',
  invalid_input: 'Проверьте введенные данные.',
  idempotency_conflict: 'Ключ операции уже использован с другими данными.',
  not_found: 'Пост недоступен или еще не опубликован.',
  invalid_cursor: 'Не удалось загрузить продолжение ленты. Обновите её.',
  publication_pending: 'Публикация продолжается. Можно повторно проверить её статус.',
  comment_pending: 'Комментарий еще сохраняется. Повторите отправку.',
  feed_unavailable: 'Сервис ленты временно недоступен.',
  post_unavailable: 'Пост временно недоступен.',
  comments_unavailable: 'Комментарии временно недоступны.',
  database_unavailable: 'База данных сервиса временно недоступна.',
  gateway_database_unavailable: 'Шлюз временно не может принять запрос.',
};

export class MiniFeedAPI {
  constructor({ fetcher = globalThis.fetch.bind(globalThis), token = null } = {}) {
    this.fetcher = fetcher;
    this.token = token;
  }

  async request(path, { method = 'GET', body, key, accept = [], signal } = {}) {
    const headers = { Accept: 'application/json' };
    if (this.token) headers.Authorization = 'Bearer ' + this.token;
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    if (key) headers['Idempotency-Key'] = key;
    let response;
    try {
      response = await this.fetcher(path, {
        method, headers, body: body === undefined ? undefined : JSON.stringify(body),
        cache: 'no-store', signal,
      });
    } catch (error) {
      if (error.name === 'AbortError') throw error;
      throw new ApiError('Нет связи с сервером. Повторите операцию с тем же ключом.');
    }
    let data;
    try {
      data = await response.json();
    } catch {
      throw new ApiError('Сервер вернул непредвиденный ответ.', response.status);
    }
    if (!response.ok && !accept.includes(response.status)) {
      throw new ApiError(messages[data.error] || 'Не удалось выполнить запрос. Повторите позже.', response.status, data);
    }
    return { status: response.status, data };
  }

  register(username, password) {
    return this.request('/register', { method: 'POST', body: { username, password } });
  }
  login(username, password) {
    return this.request('/login', { method: 'POST', body: { username, password } });
  }
  me() { return this.request('/me'); }
  logout() { return this.request('/logout', { method: 'POST' }); }
  feed(cursor = null) {
    const params = new URLSearchParams({ limit: '20' });
    if (cursor !== null) params.set('cursor', cursor);
    return this.request('/feed?' + params);
  }
  publish(operation) {
    return this.request('/posts', { method: 'POST', body: operation.body, key: operation.key });
  }
  cancelPublication(operation) {
    return this.request('/posts/cancel', { method: 'POST', key: operation.key, accept: [409] });
  }
  openPost(postId, key) {
    return this.request('/posts/' + encodeURIComponent(postId), { key });
  }
  comments(postId) {
    return this.request('/posts/' + encodeURIComponent(postId) + '/comments');
  }
  comment(operation) {
    return this.request('/posts/' + encodeURIComponent(operation.target) + '/comments',
      { method: 'POST', body: operation.body, key: operation.key });
  }
  like(operation) {
    return this.request('/posts/' + encodeURIComponent(operation.target) + '/like',
      { method: 'POST', body: operation.body, key: operation.key });
  }
}

// Сохраняет ключ до подтверждения результата. Повтор не генерирует новый UUID.
// Журнал привязан к пользователю; пароль и токен в нем никогда не хранятся.
export class OperationJournal {
  constructor(storage, owner, uuid = () => globalThis.crypto.randomUUID()) {
    this.storage = storage;
    this.owner = owner;
    this.uuid = uuid;
    this.storageKey = 'minifeed.operations.' + owner;
  }

  list() {
    try {
      const result = JSON.parse(this.storage.getItem(this.storageKey) || '[]');
      return Array.isArray(result) ? result : [];
    } catch { return []; }
  }

  save(operations) {
    this.storage.setItem(this.storageKey, JSON.stringify(operations));
  }

  pending(kind, target = '') {
    return this.list().find(op => op.kind === kind && op.target === target) || null;
  }

  begin(kind, target = '', body = {}) {
    const previous = this.pending(kind, target);
    if (previous) {
      // Незавершенная операция остается неизменной, в том числе ее тело.
      return previous;
    }
    const operation = { kind, target, key: this.uuid(), body, status: 'UNCONFIRMED' };
    this.save([...this.list(), operation]);
    return operation;
  }

  update(operation, status) {
    const updated = { ...operation, status };
    this.save(this.list().map(op => op.key === operation.key ? updated : op));
    return updated;
  }

  finish(operation) {
    this.save(this.list().filter(op => op.key !== operation.key));
  }
}

export function publicationState(response, isCancellation = false) {
  const state = response.data?.status;
  if (state === 'PUBLISHED') return 'PUBLISHED';
  if (state === 'CANCELLED') return 'CANCELLED';
  if (state === 'COMPENSATING') return 'COMPENSATING';
  if (state === 'PENDING') return 'PENDING';
  // 409 при отмене без PUBLISHED — конфликт, требующий выяснения,
  // а не доказательство завершения операции.
  if (isCancellation && response.status === 409) return 'UNCONFIRMED';
  return 'UNCONFIRMED';
}

export function statistic(value, available) {
  return available && Number.isInteger(value) && value >= 0 ? String(value) : '—';
}

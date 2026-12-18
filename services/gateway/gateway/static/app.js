import { ApiError, MiniFeedAPI, OperationJournal, publicationState, statistic } from './api.js';

const $ = id => document.getElementById(id);
const api = new MiniFeedAPI({ token: sessionStorage.getItem('minifeed.token') });
const state = {
  user: null, posts: [], cursor: null, feedBusy: false, feedVersion: 0,
  publicationBusy: false, authMode: 'login', detail: null,
  activeLikes: new Set(), commentBusy: false,
};
let toastTimer;
const create = (tag, className = '', text) => {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
};
const visible = (id, yes) => { $(id).hidden = !yes; };
function notice(id, text = '', isError = false) {
  const node = $(id);
  node.textContent = text;
  node.hidden = !text;
  node.classList.toggle('error', isError);
}
function toast(text) {
  notice('toast', text);
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => visible('toast', false), 4200);
}
function message(error) { return error instanceof ApiError ? error.message : 'Не удалось выполнить действие. Повторите позже.'; }
function journal() {
  if (!state.user) throw new ApiError('Войдите в аккаунт.',401);
  return new OperationJournal(sessionStorage, state.user.userId);
}
function uuid() { return crypto.randomUUID(); }
function initials(name) { return Array.from(String(name || 'У').trim())[0]?.toUpperCase() || 'У'; }
function dateText(value) {
  const date = new Date(value);
  if (Number.isNaN(date.valueOf())) return '';
  return new Intl.DateTimeFormat('ru-RU', { day:'numeric', month:'short', hour:'2-digit', minute:'2-digit' }).format(date);
}
function setProfile(user, token) {
  state.user = user;
  api.token = token;
  if (token) sessionStorage.setItem('minifeed.token', token);
  else sessionStorage.removeItem('minifeed.token');
  if ($('post-dialog').open) $('post-dialog').close();
  $('post-text').value = '';
  renderAccount();
}
function renderAccount() {
  const user = state.user;
  for (const id of ['header-login','header-register','sidebar-login','sidebar-register','guest-composer']) visible(id, !user);
  for (const id of ['header-user','header-logout','sidebar-logout','post-form']) visible(id, !!user);
  $('header-user').textContent = user?.username || '';
  $('account-avatar').textContent = initials(user?.username || 'М');
  $('account-title').textContent = user ? user.username : 'Привет, универсант';
  $('account-subtitle').textContent = user ? 'Ваш аккаунт активен.' : 'Присоединяйтесь к беседе.';
  renderPublication();
}
function renderPublication() {
  if (!state.user) return;
  const pending = journal().pending('post');
  if (pending) {
    $('post-text').value = pending.body.text;
    $('post-text').disabled = true;
    const descriptions = {
      PENDING: 'Публикация еще сохраняется. Проверьте ее статус или отмените публикацию.',
      COMPENSATING: 'Отмена принята. Дождитесь удаления недостающих копий.',
      UNCONFIRMED: 'Результат не подтвержден. Повтор использует исходный ключ и текст.',
    };
    notice('publication-status', descriptions[pending.status] || descriptions.UNCONFIRMED);
    $('publish-button').textContent = pending.status === 'COMPENSATING' ? 'Проверить отмену' : 'Проверить публикацию';
    visible('cancel-publication', pending.status !== 'COMPENSATING');
  } else {
    $('post-text').disabled = false;
    notice('publication-status');
    $('publish-button').textContent = 'Опубликовать ↗';
    visible('cancel-publication', false);
  }
  $('post-count').textContent = $('post-text').value.length;
  $('publish-button').disabled = state.publicationBusy;
  $('cancel-publication').disabled = state.publicationBusy;
}

function openAuth(mode='login') {
  state.authMode = mode;
  const login = mode === 'login';
  $('auth-title').textContent = login ? 'Вход в аккаунт' : 'Создайте аккаунт';
  $('auth-description').textContent = login ? 'Ваше студенческое пространство ждет вас.' : 'Станьте частью сообщества MiniFeed.';
  $('auth-submit').textContent = login ? 'Войти' : 'Зарегистрироваться';
  $('switch-auth').textContent = login ? 'Нет аккаунта? Зарегистрироваться' : 'Уже есть аккаунт? Войти';
  $('password').autocomplete = login ? 'current-password' : 'new-password';
  $('password').value = '';
  notice('auth-error');
  if (!$('auth-dialog').open) $('auth-dialog').showModal();
  $('username').focus();
}
$('auth-form').addEventListener('submit',async e => {
  e.preventDefault();
  const username = $('username').value;
  const password = $('password').value;
  $('auth-submit').disabled = true;
  $('switch-auth').disabled = true;
  notice('auth-error');
  try {
    if (state.authMode === 'register') {
      await api.register(username,password);
      openAuth('login');
      $('username').value = username;
      notice('auth-error','Аккаунт создан. Войдите с новым паролем.');
      $('password').focus();
    } else {
      const {data} = await api.login(username,password);
      setProfile({userId:data.userId, username:data.username}, data.token);
      $('password').value = '';
      $('auth-dialog').close();
      toast('Вы вошли в MiniFeed.');
      await loadFeed(true);
    }
  } catch (error) { notice('auth-error',message(error),true); }
  finally { $('auth-submit').disabled = false; $('switch-auth').disabled = false; }
});
async function logout() {
  if (state.publicationBusy || state.commentBusy || state.activeLikes.size) {
    toast('Дождитесь завершения активного запроса.');
    return;
  }
  try { await api.logout(); }
  catch (error) {
    if (!(error instanceof ApiError && error.status === 401)) {
      toast(message(error));
      return;
    }
  }
  setProfile(null,null);
  toast('Вы вышли из аккаунта.');
  await loadFeed(true);
}
function sessionError(error) {
  if (!(error instanceof ApiError && error.status === 401)) return false;
  setProfile(null,null);
  openAuth();
  notice('auth-error','Сессия истекла. Войдите снова.',true);
  void loadFeed(true);
  return true;
}
['header-login','sidebar-login','composer-login'].forEach(id => $(id).addEventListener('click',()=>openAuth()));
['header-register','sidebar-register'].forEach(id => $(id).addEventListener('click',()=>openAuth('register')));
['header-logout','sidebar-logout'].forEach(id => $(id).addEventListener('click',logout));
$('switch-auth').addEventListener('click',()=>openAuth(state.authMode==='login'?'register':'login'));
document.querySelectorAll('[data-close]').forEach(button => button.addEventListener('click',()=>$(button.dataset.close).close()));
$('auth-dialog').addEventListener('close',()=>{ $('password').value=''; });
['about-button','sidebar-about'].forEach(id => $(id).addEventListener('click',()=>$('about-dialog').showModal()));
$('year-button').addEventListener('click',()=>toast('1724 — год основания Санкт-Петербургского университета. Двенадцать окон — отсылка к зданию Двенадцати коллегий.'));

function postHeader(post) {
  const head = create('div','post-header');
  const avatar = create('span','avatar',initials(post.authorName || post.authorId));
  avatar.setAttribute('aria-hidden','true');
  const meta = create('div','post-meta');
  meta.append(create('div','post-author',post.authorName || post.authorId),create('div','post-date',dateText(post.createdAt)));
  head.append(avatar,meta);
  return head;
}
function icon(className, text) {
  const span = create('span',className,text);
  span.setAttribute('aria-hidden','true');
  return span;
}
function postCard(post, detail=false) {
  const article = create('article','panel post-card');
  article.dataset.postId = post.postId;
  article.append(postHeader(post));
  const content = create('p','post-text',post.text);
  if (detail) article.append(content);
  else {
    const opener = create('button','post-open');
    opener.type='button';
    opener.setAttribute('aria-label','Открыть публикацию');
    opener.append(content);
    opener.addEventListener('click',()=>openPost(post.postId));
    article.append(opener);
  }
  const actions = create('div','post-actions');
  const pending = state.user && journal().pending('like',post.postId);
  const like = create('button','action'+(post.likedByMe?' liked':''));
  like.type='button';
  like.disabled=state.activeLikes.has(post.postId);
  like.setAttribute('aria-label',pending ? 'Повторить действие с лайком' : post.likedByMe ? 'Убрать лайк':'Поставить лайк');
  like.setAttribute('aria-pressed',String(!!post.likedByMe));
  like.append(icon('heart',post.likedByMe?'♥':'♡'),create('span','',statistic(post.likes,post.statsAvailable)),create('span','',pending?'Повторить':''));
  like.addEventListener('click',()=>changeLike(post));
  const views=create('span','action');
  views.setAttribute('aria-label','Просмотры: '+statistic(post.views,post.statsAvailable));
  views.append(icon('vision'),create('span','',statistic(post.views,post.statsAvailable)));
  actions.append(like,views);
  if (!detail) {
    const comments=create('button','action');
    comments.type='button'; comments.append(icon('comment-icon'),create('span','','Комментарии'));
    comments.addEventListener('click',()=>openPost(post.postId));
    const open=create('button','action open-action','Открыть ↗');
    open.type='button';open.addEventListener('click',()=>openPost(post.postId));
    actions.append(comments,open);
  }
  article.append(actions);
  return article;
}
function renderFeed() {
  $('feed-items').replaceChildren(...state.posts.map(post=>postCard(post)));
  visible('feed-empty',!state.feedBusy && !state.posts.length && $('feed-notice').hidden);
  visible('more-button',state.cursor!==null);
  $('more-button').disabled = state.feedBusy;
}
async function loadFeed(reset=false) {
  if (state.feedBusy && !reset) return;
  const version = ++state.feedVersion;
  state.feedBusy=true;
  $('refresh-feed').disabled=true;
  $('more-button').disabled=true;
  if (reset) {
    state.posts=[]; state.cursor=null;
    visible('feed-empty',false);
    $('feed-items').replaceChildren(create('div','panel skeleton'),create('div','panel skeleton'));
    visible('more-button',false);
  }
  notice('feed-notice');
  try {
    const {data} = await api.feed(reset?null:state.cursor);
    if (state.feedVersion!==version) return;
    const existing = new Set(state.posts.map(p=>p.postId));
    for (const item of data.items) {
      if (!existing.has(item.postId)) { state.posts.push(item); existing.add(item.postId); }
    }
    state.cursor=data.nextCursor;
    if (data.statsAvailable===false) notice('feed-notice','Статистика временно недоступна. Лента и публикации работают.');
  } catch (error) {
    if (state.feedVersion!==version) return;
    if (sessionError(error)) return;
    notice('feed-notice',message(error),true);
  } finally {
    if (state.feedVersion===version) {
      state.feedBusy=false;
      $('refresh-feed').disabled=false;
      renderFeed();
    }
  }
}
$('refresh-feed').addEventListener('click',()=>loadFeed(true));
$('more-button').addEventListener('click',()=>loadFeed(false));
$('post-text').addEventListener('input',()=>{ $('post-count').textContent=$('post-text').value.length; });

async function publish(cancel=false) {
  if (!state.user) { openAuth(); return; }
  if (state.publicationBusy) return;
  const book=journal();
  let operation=book.pending('post');
  if (!operation && cancel) return;
  if (!operation) {
    const text=$('post-text').value.trim();
    if (!text) { toast('Введите текст публикации.'); return; }
    operation=book.begin('post','',{text});
  }
  if (operation.status==='COMPENSATING') cancel=true;
  state.publicationBusy=true;
  renderPublication();
  try {
    const response=await (cancel?api.cancelPublication(operation):api.publish(operation));
    const status=publicationState(response,cancel);
    if (status==='PUBLISHED' || status==='CANCELLED') {
      book.finish(operation);
      $('post-text').value='';
      if (status==='PUBLISHED') toast(cancel?'Пост уже опубликован, отмена невозможна.':'Публикация появилась в ленте.');
      else toast('Публикация отменена.');
      await loadFeed(true);
    } else {
      book.update(operation,status);
      toast(status==='COMPENSATING'?'Отмена принята. Проверьте состояние позже.':'Операция пока не завершена.');
    }
  } catch (error) {
    if (sessionError(error)) return;
    if (error.body?.error==='publication_pending') book.update(operation,'PENDING');
    else if (error.status===422 && operation.status==='UNCONFIRMED') book.finish(operation);
    notice('publication-status',message(error),true);
    toast(message(error));
  } finally {
    state.publicationBusy=false;
    renderPublication();
  }
}
$('post-form').addEventListener('submit',e=>{ e.preventDefault(); void publish(); });
$('cancel-publication').addEventListener('click',()=>publish(true));

function updatePost(postId, fields) {
  state.posts=state.posts.map(post=>post.postId===postId?{...post,...fields}:post);
  if (state.detail?.id===postId && state.detail.post) state.detail.post={...state.detail.post,...fields};
  renderFeed();
  renderDetail();
}
async function changeLike(post) {
  if (!state.user) { openAuth(); return; }
  const postId=post.postId;
  if (state.activeLikes.has(postId)) return;
  const book=journal();
  const operation=book.pending('like',postId)||book.begin('like',postId,{liked:!post.likedByMe});
  state.activeLikes.add(postId);
  renderFeed(); renderDetail();
  try {
    const {data}=await api.like(operation);
    book.finish(operation);
    updatePost(postId,{likedByMe:data.liked});
    toast(data.liked?'Лайк поставлен.':'Лайк снят.');
    // Счетчик обновляется асинхронно. Не выдаем локальный прогноз за число Stats.
  } catch (error) {
    if (sessionError(error)) return;
    if ([404,409,422].includes(error.status)) book.finish(operation);
    if ($('post-dialog').open) notice('detail-notice',message(error),true);
    toast(message(error));
  } finally {
    state.activeLikes.delete(postId);
    renderFeed(); renderDetail();
  }
}

async function openPost(id) {
  state.detail={id,key:uuid(),post:null,loading:false,comments:[],commentsLoaded:false};
  $('detail-post').replaceChildren();
  $('comment-items').replaceChildren();
  $('comment-text').value='';
  notice('detail-notice','Загрузка публикации…');
  notice('comments-notice');
  visible('retry-open',false);visible('detail-controls',false);visible('comment-section',false);
  if (!$('post-dialog').open) $('post-dialog').showModal();
  await loadDetail(true);
}
function renderDetail() {
  if (!$('post-dialog').open || !state.detail?.post) return;
  $('detail-post').replaceChildren(postCard(state.detail.post,true));
  visible('detail-controls',true);
  visible('comment-section',true);
  visible('comment-guest',!state.user);
  visible('comment-form',!!state.user);
  renderCommentForm();
}
async function loadDetail(first=false) {
  const detail=state.detail;
  if (!detail || detail.loading) return;
  detail.loading=true;
  $('refresh-detail').disabled=true; $('retry-open').disabled=true;
  try {
    const {data}=await api.openPost(detail.id,detail.key);
    if (state.detail!==detail) return;
    detail.post=data;
    notice('detail-notice',data.statsAvailable===false?'Счетчики временно недоступны.':'');
    visible('retry-open',false);
    updatePost(detail.id,{likes:data.likes,views:data.views,likedByMe:data.likedByMe,statsAvailable:data.statsAvailable});
    if (first || !detail.commentsLoaded) await loadComments();
  } catch (error) {
    if (state.detail!==detail) return;
    if (sessionError(error)) return;
    notice('detail-notice',message(error),true);
    visible('retry-open',!detail.post);
  } finally {
    detail.loading=false;
    if (state.detail===detail) { $('refresh-detail').disabled=false;$('retry-open').disabled=false;renderDetail(); }
  }
}
$('retry-open').addEventListener('click',()=>loadDetail(true));
// Повтор того же GET с сохраненным ключом обновляет счетчики без нового просмотра.
$('refresh-detail').addEventListener('click',()=>loadDetail());
$('post-dialog').addEventListener('close',()=>{ state.detail=null; });

function renderCommentForm() {
  if (!state.user || !state.detail) return;
  const pending=journal().pending('comment',state.detail.id);
  if (pending) $('comment-text').value=pending.body.text;
  $('comment-text').disabled=!!pending || state.commentBusy;
  $('send-comment').textContent=pending?'Повторить отправку':'Отправить';
  $('send-comment').disabled=state.commentBusy;
  $('comment-count').textContent=$('comment-text').value.length;
}
function renderComments() {
  const detail=state.detail;
  if (!detail) return;
  $('comment-items').replaceChildren(...detail.comments.map(comment=>{
    const row=create('article','comment-card');
    row.append(postHeader(comment),create('p','post-text',comment.text));
    return row;
  }));
  visible('comments-empty',detail.commentsLoaded && !detail.comments.length);
}
async function loadComments() {
  const detail=state.detail;
  if (!detail || detail.commentsLoading) return;
  detail.commentsLoading=true;$('refresh-comments').disabled=true;
  notice('comments-notice');
  try {
    const {data}=await api.comments(detail.id);
    if (state.detail!==detail) return;
    detail.comments=data.items;detail.commentsLoaded=true;renderComments();
  } catch (error) {
    if (state.detail!==detail) return;
    if (sessionError(error)) return;
    notice('comments-notice',message(error),true);
  } finally {
    detail.commentsLoading=false;
    if(state.detail===detail) $('refresh-comments').disabled=false;
  }
}
$('refresh-comments').addEventListener('click',loadComments);
$('comment-text').addEventListener('input',()=>{ $('comment-count').textContent=$('comment-text').value.length; });
$('comment-form').addEventListener('submit',async e=>{
  e.preventDefault();
  if (!state.user || !state.detail || state.commentBusy) return;
  const detail=state.detail,book=journal();
  let operation=book.pending('comment',detail.id);
  if (!operation) {
    const text=$('comment-text').value.trim();
    if (!text) { notice('comments-notice','Введите текст комментария.',true);return; }
    operation=book.begin('comment',detail.id,{text});
  }
  state.commentBusy=true;renderCommentForm();
  notice('comments-notice');
  try {
    const {data}=await api.comment(operation);
    book.finish(operation);
    if (state.detail===detail) {
      $('comment-text').value='';
      if(!detail.comments.some(c=>c.commentId===data.commentId)) detail.comments.push(data);
      renderComments();await loadComments();
    }
    toast('Комментарий опубликован.');
  } catch(error) {
    if(sessionError(error)) return;
    if ([404,409,422].includes(error.status)) book.finish(operation);
    if(state.detail===detail) notice('comments-notice',message(error),true);
  } finally {
    state.commentBusy=false;renderCommentForm();
  }
});

async function init() {
  if(api.token) {
    try {
      const {data}=await api.me();
      setProfile(data,api.token);
    } catch(error) {
      setProfile(null,null);
      if(error.status!==401) toast(message(error));
    }
  } else renderAccount();
  await loadFeed(true);
}
void init();

import {VideoRTC} from '/video-rtc.js';

const $ = id => document.getElementById(id);
const wall = $('wall');

const MESSAGES = {
  password_too_short: 'Mật khẩu cần ít nhất 8 ký tự.',
  wrong_password: 'Mật khẩu không đúng.',
  already_set_up: 'Mật khẩu đã được đặt trước đó. Hãy tải lại trang để đăng nhập.',
  invalid_serial: 'Số serial chỉ gồm chữ và số, dài từ 8 đến 32 ký tự.',
  invalid_username: 'Tài khoản đang trống hoặc có ký tự không dùng được.',
  password_required: 'Hãy nhập mật khẩu của thiết bị.',
  duplicate_serial: 'Thiết bị có số serial này đã được thêm.',
  invalid_channel: 'Số kênh phải từ 1 đến 256.',
  invalid_name: 'Tên kênh phải từ 1 đến 60 ký tự.',
  not_found: 'Mục này không còn tồn tại.',
};

async function api(method, path, body) {
  let response;
  try {
    response = await fetch(path, {
      method,
      headers: body && {'Content-Type': 'application/json'},
      body: body && JSON.stringify(body),
    });
  } catch {
    throw new Error('Không kết nối được tới máy chủ web. Hãy kiểm tra xem nó còn chạy không.');
  }
  if (response.ok) return response.status === 204 ? null : response.json();

  const {error} = await response.json().catch(() => ({}));
  if (error === 'login_required') location.reload();
  throw new Error(MESSAGES[error] ?? 'Máy chủ web gặp lỗi. Xem log của container để biết chi tiết.');
}

/** Run an action for a form, showing its error there. */
async function submit(form, action) {
  const error = form.querySelector('.error');
  const button = form.querySelector('.primary');
  error.hidden = true;
  button.disabled = true;
  try {
    await action(Object.fromEntries(new FormData(form)));
  } catch (e) {
    error.textContent = e.message;
    error.hidden = false;
  } finally {
    button.disabled = false;
  }
}

/* Video */

const MediaSourceType = window.ManagedMediaSource ?? window.MediaSource;
const playsH265 = !!MediaSourceType?.isTypeSupported('video/mp4; codecs="hvc1.1.6.L153.B0"');

class CameraView extends VideoRTC {
  constructor() {
    super();
    this.mode = 'mse,mp4';
    this.visibilityThreshold = 0.05;
    this.RECONNECT_TIMEOUT = 5000;
    this.muted = true;
    this.lastTime = 0;
  }

  oninit() {
    super.oninit();
    this.video.controls = false;
    this.video.muted = this.muted;
    this.video.addEventListener('playing', () => this.report('playing'));
  }

  report(state) {
    this.dispatchEvent(new CustomEvent('state', {detail: state}));
  }

  onopen() {
    const modes = super.onopen();
    this.onmessage.app = msg => {
      if (msg.type === 'error') this.report(msg.value);
    };
    return modes;
  }

  onclose() {
    this.report('connecting');
    return super.onclose();
  }

  play(url) {
    if (url === undefined) return super.play();
    if (this.video) {
      clearTimeout(this.reconnectTID);
      this.reconnectTID = 0;
      this.ondisconnect();
    }
    this.report('connecting');
    this.src = url;
  }

  /** Reconnect if the picture has been frozen since the last check. */
  check() {
    if (!this.ws || document.hidden || Date.now() - this.connectTS < 20000) return;
    if (this.video.currentTime === this.lastTime) this.ws.close();
    this.lastTime = this.video.currentTime;
  }
}
customElements.define('camera-view', CameraView);

class Tile {
  constructor(channel) {
    this.id = channel.id;
    this.element = $('tile').content.firstElementChild.cloneNode(true);
    this.view = document.createElement('camera-view');
    this.element.prepend(this.view);
    this.state = this.element.querySelector('.state');
    this.main = false;
    this.h264 = false;

    this.element.querySelector('.open').onclick = () => focus(focused === this ? null : this);
    this.element.querySelector('.controls').onclick = e => this[e.target.dataset.do]?.();
    this.view.addEventListener('state', e => this.report(e.detail));
    this.label();
  }

  update(channel, device) {
    this.name = channel.name;
    this.element.querySelector('.name').textContent = channel.name;
    this.element.querySelector('.open').setAttribute('aria-label', `Mở ${channel.name}`);

    const h264 = channel.codec === 'H265' && !playsH265;
    const usable = device.status.ready && !device.status.unauthorized;
    if (usable && !this.usable) {
      this.h264 ||= h264;
      this.usable = true;
      this.start();
    } else if (!usable) {
      this.usable = false;
      this.state.textContent = deviceStatus(device).text;
    }
  }

  start() {
    if (this.usable) this.view.play(`/live/${this.id}?main=${this.main}&h264=${this.h264}`);
  }

  report(state) {
    if (!this.usable) return;
    if (state === 'playing') {
      this.state.textContent = '';
    } else if (state === 'connecting') {
      this.state.textContent = 'Đang tải hình…';
    } else if (state.includes('codecs') && !this.h264) {
      // the browser cannot play what the camera sends
      this.h264 = true;
      this.start();
    } else {
      this.state.textContent = 'Kênh này chưa có hình. Web sẽ tự thử lại.';
    }
  }

  label() {
    const set = (name, text, pressed) => {
      const button = this.element.querySelector(`[data-do=${name}]`);
      button.textContent = text;
      button.setAttribute('aria-pressed', pressed);
    };
    set('quality', 'Nét cao', this.main);
    set('sound', 'Âm thanh', !this.view.muted);
  }

  quality(main = !this.main) {
    if (this.main === main) return;
    this.main = main;
    this.label();
    this.start();
  }

  sound(on = this.view.muted) {
    this.view.muted = !on;
    if (this.view.video) this.view.video.muted = !on;
    this.label();
  }

  fullscreen() {
    if (document.fullscreenElement) document.exitFullscreen();
    else if (this.element.requestFullscreen) this.element.requestFullscreen();
    else this.view.video.webkitEnterFullscreen?.(); // iPhone
  }

  close() {
    focus(null);
  }
}

/* Wall */

const tiles = new Map();
let devices = [];
let focused = null;

function focus(tile) {
  if (focused && focused !== tile) {
    focused.element.classList.remove('focused');
    focused.sound(false);
    focused.quality(false);
  }
  focused = tile;
  tile?.element.classList.add('focused');
  tile?.quality(true);
  layout();
  if (tile) window.scrollTo({top: 0});
}

function layout() {
  const count = tiles.size;
  const columns = Math.max(1, Math.ceil(Math.sqrt(count)));
  wall.style.setProperty('--cols', columns);
  wall.style.setProperty('--rows', Math.min(columns, Math.ceil(count / columns)) || 1);
  wall.style.setProperty('--others', Math.max(1, count - 1));
  wall.classList.toggle('has-focus', !!focused);
  wall.classList.toggle('alone', count === 1);
}

document.addEventListener('keydown', e => {
  if (!focused || document.querySelector('dialog[open]') || document.fullscreenElement) return;
  const list = [...tiles.values()];
  const step = {ArrowLeft: -1, ArrowRight: 1}[e.key];
  if (e.key === 'Escape') focus(null);
  else if (step) focus(list.at((list.indexOf(focused) + step) % list.length));
});

function deviceStatus({status}) {
  const bad = text => ({text, bad: true});
  const error = status.error ?? '';

  if (status.unauthorized) {
    return bad('Thiết bị từ chối tài khoản hoặc mật khẩu. Hãy sửa lại; web sẽ không tự thử tiếp để tránh bị khóa tài khoản.');
  }
  if (status.scanned !== null && status.ready) {
    return {text: `Đang tìm kênh: đã dò ${status.scanned}/${status.scan_total}`};
  }
  if (!status.ready) {
    if (!error) return {text: 'Đang kết nối tới thiết bị…'};
    if (error.includes('requires authentication')) {
      return bad('Thiết bị này đòi xác thực khi tạo kết nối, web chưa hỗ trợ.');
    }
    if (error.includes('404')) return bad('Không tìm thấy thiết bị. Hãy kiểm tra số serial và xem thiết bị có đang online không.');
    if (error.includes('--relay')) return bad('Không nối thẳng được. Hãy bật kết nối qua máy chủ trung gian.');
    return bad('Mất kết nối tới thiết bị. Web đang tự thử lại.');
  }
  if (status.scan_error) return bad('Chưa dò xong các kênh. Hãy bấm "Tìm lại kênh".');
  return {text: 'Đang kết nối tốt'};
}

function render() {
  const channels = devices.flatMap(device => device.channels.map(channel => ({channel, device})));

  for (const [id, tile] of tiles) {
    if (channels.some(({channel}) => channel.id === id)) continue;
    if (focused === tile) focus(null);
    tile.element.remove();
    tiles.delete(id);
  }
  for (const {channel, device} of channels) {
    let tile = tiles.get(channel.id);
    if (!tile) {
      tile = new Tile(channel);
      tiles.set(channel.id, tile);
      wall.append(tile.element);
    }
    tile.update(channel, device);
  }
  layout();

  const scanning = devices.find(d => d.status.scanned !== null);
  const problem = devices.find(d => deviceStatus(d).bad);
  const notable = scanning ?? problem;
  $('summary').textContent = notable
    ? `${notable.name}: ${deviceStatus(notable).text}`
    : channels.length ? `${channels.length} kênh` : '';

  $('empty').hidden = channels.length > 0;
  $('empty-add').hidden = devices.length > 0;
  $('open-add').hidden = devices.length === 0;
  if (!devices.length) {
    $('empty-title').textContent = 'Chưa có camera nào';
    $('empty-text').textContent = 'Nhập số serial và tài khoản của camera hoặc đầu ghi. Web sẽ tự tìm các kênh đang có hình.';
  } else {
    $('empty-title').textContent = scanning ? 'Đang tìm các kênh có hình' : 'Chưa tìm thấy kênh nào';
    $('empty-text').textContent = devices.map(d => `${d.name}: ${deviceStatus(d).text}`).join(' ');
  }
  renderDevices();
}

/* Device list */

function renderDevices() {
  const list = $('device-list');
  if (!$('devices').open) return;
  // leave fields alone while they are being edited
  if (list.contains(document.activeElement) && document.activeElement.matches('input')) return;

  list.replaceChildren(...devices.map(device => {
    const element = $('device').content.firstElementChild.cloneNode(true);
    const {text, bad} = deviceStatus(device);
    element.querySelector('h3').textContent = device.name;
    element.querySelector('.status').textContent = text;
    element.querySelector('.status').classList.toggle('bad', !!bad);

    const progress = element.querySelector('progress');
    progress.hidden = device.status.scanned === null;
    progress.max = device.status.scan_total || 1;
    progress.value = device.status.scanned ?? 0;

    element.querySelector('ul').append(...device.channels.map(channel => channelRow(channel)));

    element.querySelector('.add-channel').onsubmit = e => {
      e.preventDefault();
      const number = Number(new FormData(e.target).get('number'));
      document.activeElement.blur();
      act(() => api('POST', `/api/devices/${device.id}/channels`, {number}));
    };
    element.querySelector('[data-do=scan]').disabled = device.status.scanned !== null || device.status.unauthorized;
    element.querySelector('[data-do=scan]').onclick = () => act(() => api('POST', `/api/devices/${device.id}/scan`));
    element.querySelector('[data-do=edit]').onclick = () => editDevice(device);
    element.querySelector('[data-do=delete]').onclick = () => {
      if (confirm(`Xóa thiết bị "${device.name}" và các kênh của nó khỏi web?`)) {
        act(() => api('DELETE', `/api/devices/${device.id}`));
      }
    };
    return element;
  }));
}

function channelRow(channel) {
  const row = document.createElement('li');
  const number = document.createElement('span');
  const name = document.createElement('input');
  const remove = document.createElement('button');

  number.textContent = channel.number;
  name.value = channel.name;
  name.maxLength = 60;
  name.setAttribute('aria-label', `Tên của kênh ${channel.number}`);
  name.onchange = () => act(() => api('PUT', `/api/channels/${channel.id}`, {name: name.value}));
  name.onkeydown = e => e.key === 'Enter' && name.blur();
  remove.textContent = 'Bỏ';
  remove.setAttribute('aria-label', `Bỏ ${channel.name}`);
  remove.onclick = () => act(() => api('DELETE', `/api/channels/${channel.id}`));

  row.append(number, name, remove);
  return row;
}

async function act(action) {
  try {
    await action();
  } catch (e) {
    alert(e.message);
  }
  await refresh();
}

function editDevice(device) {
  const form = $('device-form');
  form.reset();
  form.querySelector('.error').hidden = true;
  form.serial.value = device?.serial ?? '';
  form.username.value = device?.username ?? '';
  form.elements.name.value = device?.name ?? '';
  form.relay.checked = device?.relay ?? true;
  form.password.required = !device;
  form.password.placeholder = device ? 'Để trống nếu không đổi' : '';
  $('device-title').textContent = device ? `Sửa ${device.name}` : 'Thêm thiết bị';
  $('device-submit').textContent = device ? 'Lưu' : 'Thêm và tìm kênh';

  form.onsubmit = e => {
    e.preventDefault();
    submit(form, async data => {
      const body = {...data, relay: form.relay.checked};
      await api(device ? 'PUT' : 'POST', device ? `/api/devices/${device.id}` : '/api/devices', body);
      $('device-dialog').close();
      await refresh();
    });
  };
  $('device-dialog').showModal();
}

/* Start */

let timer;
async function refresh() {
  clearTimeout(timer);
  try {
    devices = await api('GET', '/api/devices');
    render();
  } catch (e) {
    $('summary').textContent = e.message;
  }
  const busy = devices.some(d => !d.status.ready || d.status.scanned !== null);
  timer = setTimeout(refresh, busy ? 1500 : 8000);
}

function showGate(setup) {
  $('gate-title').textContent = setup ? 'Đặt mật khẩu cho trang này' : 'Đăng nhập';
  $('gate-text').textContent = setup
    ? 'Ai có mật khẩu này đều xem được camera của bạn. Dùng ít nhất 8 ký tự, khác với mật khẩu camera.'
    : 'Nhập mật khẩu của trang xem camera.';
  $('gate-submit').textContent = setup ? 'Đặt mật khẩu' : 'Đăng nhập';
  const form = $('gate-form');
  form.password.autocomplete = setup ? 'new-password' : 'current-password';
  form.onsubmit = e => {
    e.preventDefault();
    submit(form, async data => {
      await api('POST', setup ? '/api/setup' : '/api/login', data);
      form.reset();
      $('gate').hidden = true;
      await showApp();
    });
  };
  $('gate').hidden = false;
  form.password.focus();
}

async function showApp() {
  $('app').hidden = false;
  $('open-add').onclick = $('empty-add').onclick = () => editDevice();
  $('open-devices').onclick = () => {
    $('devices').showModal();
    renderDevices();
  };
  $('logout').onclick = async () => {
    await api('POST', '/api/logout').catch(() => {});
    location.reload();
  };
  setInterval(() => tiles.forEach(tile => tile.view.check()), 10000);
  await refresh();
}

for (const dialog of document.querySelectorAll('dialog')) {
  dialog.addEventListener('click', e => {
    if (e.target === dialog || e.target.closest('[data-close]')) dialog.close();
  });
}

try {
  const {setup, logged_in} = await api('GET', '/api/state');
  if (logged_in) await showApp();
  else showGate(setup);
} catch (e) {
  document.body.append(e.message);
}

const CHUNK_SIZE = 16 * 1024;
const BUFFERED_AMOUNT_HIGH = 1024 * 1024;
const BUFFERED_AMOUNT_LOW = 256 * 1024;
const HEARTBEAT_INTERVAL = 5000;
const MAX_BUFFER_AMOUNT = 8 * 1024 * 1024;

let socket = null;
let pc = null;
let dataChannel = null;
let isInitiator = false;
let localName = '';
let roomId = '';

let outgoingFile = null;
let outgoingOffset = 0;
let outgoingPaused = false;
let outgoingStartTime = 0;
let outgoingLastSentTime = 0;
let outgoingLastSentBytes = 0;
let outgoingCancelFlag = false;
let heartbeatTimer = null;

let incomingMeta = null;
let incomingChunks = [];
let incomingReceived = 0;
let incomingStartTime = 0;
let incomingLastReceivedTime = 0;
let incomingLastReceivedBytes = 0;
let incomingPaused = false;

const iceServers = [
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun1.l.google.com:19302' }
];

const $ = (id) => document.getElementById(id);

function log(msg, type = 'info') {
  const el = $('log');
  const time = new Date().toLocaleTimeString();
  const div = document.createElement('div');
  div.className = `log-entry log-${type}`;
  div.textContent = `[${time}] ${msg}`;
  el.appendChild(div);
  el.scrollTop = el.scrollHeight;
}

function formatBytes(bytes) {
  if (bytes === 0) return '0 B';
  const k = 1024;
  const sizes = ['B', 'KB', 'MB', 'GB'];
  const i = Math.floor(Math.log(bytes) / Math.log(k));
  return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
}

function formatSpeed(bytesPerSec) {
  if (!bytesPerSec || bytesPerSec < 0) return '0 KB/s';
  return formatBytes(bytesPerSec) + '/s';
}

function joinRoom() {
  const room = $('room-input').value.trim();
  const name = $('name-input').value.trim();
  if (!room || !name) {
    $('login-error').textContent = '请填写房间号和昵称';
    return;
  }

  roomId = room;
  localName = name;

  socket = io();

  socket.on('connect', () => {
    log('已连接信令服务器');
    socket.emit('room:join', { roomId, name });
  });

  socket.on('disconnect', () => {
    log('信令服务器连接断开', 'warn');
    stopHeartbeat();
  });

  socket.on('error', (data) => {
    $('login-error').textContent = data.message || '错误';
    log(data.message || '错误', 'error');
  });

  socket.on('room:joined', (data) => {
    isInitiator = data.isInitiator;
    $('login-panel').classList.add('hidden');
    $('room-panel').classList.remove('hidden');
    $('room-id').textContent = data.roomId;
    $('role-text').textContent = isInitiator
      ? '你是发起者，等待对方加入后将自动建立连接'
      : '你是接收者，等待发起者建立连接';
    $('conn-status').textContent = isInitiator ? '等待对方加入...' : '等待发起者发起连接...';
    log(`已加入房间 ${data.roomId}，身份：${isInitiator ? '发起者' : '接收者'}`);
  });

  socket.on('room:info', (data) => {
    const list = $('users-list');
    list.innerHTML = '';
    data.users.forEach((u) => {
      const li = document.createElement('li');
      li.textContent = u.name + (u.id === socket.id ? ' (你)' : '');
      list.appendChild(li);
    });
  });

  socket.on('room:ready', () => {
    log('对方已加入，开始建立 WebRTC 连接...');
    $('conn-status').textContent = '建立连接中...';
    createPeerConnection();
    setupDataChannel();
    pc.createOffer()
      .then((offer) => pc.setLocalDescription(offer))
      .then(() => {
        socket.emit('signal', {
          type: 'offer',
          payload: pc.localDescription
        });
        log('已发送 SDP Offer');
      })
      .catch((err) => log('创建 Offer 失败: ' + err, 'error'));
  });

  socket.on('peer:left', () => {
    log('对方已离开', 'warn');
    $('conn-status').textContent = '对方已离开';
    stopHeartbeat();
    if (dataChannel) {
      try { dataChannel.close(); } catch (e) {}
      dataChannel = null;
    }
    if (pc) {
      try { pc.close(); } catch (e) {}
      pc = null;
    }
  });

  socket.on('signal', async (data) => {
    if (data.type === 'offer') {
      log('收到 SDP Offer');
      if (!pc) createPeerConnection();
      await pc.setRemoteDescription(new RTCSessionDescription(data.payload));
      const answer = await pc.createAnswer();
      await pc.setLocalDescription(answer);
      socket.emit('signal', {
        type: 'answer',
        payload: pc.localDescription
      });
      log('已发送 SDP Answer');
    } else if (data.type === 'answer') {
      log('收到 SDP Answer');
      await pc.setRemoteDescription(new RTCSessionDescription(data.payload));
    } else if (data.type === 'ice') {
      if (data.payload) {
        try {
          await pc.addIceCandidate(new RTCIceCandidate(data.payload));
        } catch (e) {
          log('添加 ICE 候选失败: ' + e, 'warn');
        }
      }
    }
  });
}

function createPeerConnection() {
  pc = new RTCPeerConnection({ iceServers });

  pc.onicecandidate = (e) => {
    if (e.candidate) {
      socket.emit('signal', {
        type: 'ice',
        payload: e.candidate
      });
    }
  };

  pc.oniceconnectionstatechange = () => {
    log('ICE 连接状态: ' + pc.iceConnectionState);
    $('conn-status').textContent = 'ICE: ' + pc.iceConnectionState;

    if (pc.iceConnectionState === 'connected') {
      $('conn-status').textContent = '已连接 ✓';
      startHeartbeat();
    } else if (pc.iceConnectionState === 'failed' || pc.iceConnectionState === 'disconnected') {
      log('连接失败或断开，尝试重连...', 'warn');
      $('conn-status').textContent = '连接断开，尝试重连...';
      if (pc) {
        try { pc.restartIce(); } catch (e) {}
      }
    }
  };

  pc.ondatachannel = (e) => {
    dataChannel = e.channel;
    setupDataChannelHandlers();
    log('收到对方 DataChannel');
  };

  pc.onconnectionstatechange = () => {
    log('连接状态: ' + pc.connectionState);
    if (pc.connectionState === 'connected') {
      $('conn-status').textContent = '已连接 ✓';
      startHeartbeat();
    } else if (pc.connectionState === 'failed') {
      log('连接失败', 'error');
      $('conn-status').textContent = '连接失败';
    } else if (pc.connectionState === 'disconnected') {
      log('连接断开', 'warn');
      $('conn-status').textContent = '连接断开';
      stopHeartbeat();
    }
  };
}

function setupDataChannel() {
  if (!pc) return;
  dataChannel = pc.createDataChannel('file-transfer', {
    ordered: true,
    negotiated: false
  });
  setupDataChannelHandlers();
  log('已创建 DataChannel');
}

function setupDataChannelHandlers() {
  if (!dataChannel) return;

  dataChannel.binaryType = 'arraybuffer';

  dataChannel.onopen = () => {
    log('DataChannel 已打开');
    $('conn-status').textContent = '数据通道已就绪 ✓';
    startHeartbeat();
  };

  dataChannel.onclose = () => {
    log('DataChannel 已关闭', 'warn');
    stopHeartbeat();
  };

  dataChannel.onerror = (e) => {
    log('DataChannel 错误: ' + (e.error ? e.error.message : e), 'error');
  };

  dataChannel.onmessage = (e) => {
    handleIncomingMessage(e.data);
  };
}

function startHeartbeat() {
  if (heartbeatTimer) return;
  heartbeatTimer = setInterval(() => {
    if (dataChannel && dataChannel.readyState === 'open') {
      try {
        dataChannel.send(JSON.stringify({ type: 'heartbeat', ts: Date.now() }));
      } catch (e) {
        log('心跳发送失败: ' + e, 'warn');
      }
    }
  }, HEARTBEAT_INTERVAL);
}

function stopHeartbeat() {
  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }
}

function handleIncomingMessage(data) {
  if (typeof data === 'string') {
    try {
      const msg = JSON.parse(data);
      if (msg.type === 'heartbeat') {
        return;
      }
      if (msg.type === 'file-info') {
        handleFileInfo(msg);
      } else if (msg.type === 'file-end') {
        handleFileEnd(msg);
      } else if (msg.type === 'cancel') {
        handleCancel();
      } else if (msg.type === 'pause-request') {
        handlePauseRequest();
      } else if (msg.type === 'resume-request') {
        handleResumeRequest();
      }
    } catch (e) {
      log('解析消息失败: ' + e, 'error');
    }
  } else if (data instanceof ArrayBuffer) {
    handleFileChunk(data);
  }
}

function handleFileInfo(msg) {
  incomingMeta = {
    name: msg.name,
    size: msg.size,
    type: msg.type || 'application/octet-stream'
  };
  incomingChunks = [];
  incomingReceived = 0;
  incomingStartTime = Date.now();
  incomingLastReceivedTime = Date.now();
  incomingLastReceivedBytes = 0;

  $('incoming-name').textContent = msg.name;
  $('incoming-size').textContent = formatBytes(msg.size);
  $('incoming-bar').style.width = '0%';
  $('incoming-percent').textContent = '0%';
  $('incoming-speed').textContent = '0 KB/s';
  $('download-link').classList.add('hidden');
  $('incoming-controls').classList.remove('hidden');
  $('pause-receive-btn').classList.remove('hidden');
  $('resume-receive-btn').classList.add('hidden');
  $('incoming-box').classList.remove('hidden');
  $('no-incoming').classList.add('hidden');

  log(`接收文件: ${msg.name} (${formatBytes(msg.size)})`);
}

function handleFileChunk(buffer) {
  if (!incomingMeta) return;

  incomingChunks.push(buffer);
  incomingReceived += buffer.byteLength;

  const percent = Math.min(100, (incomingReceived / incomingMeta.size) * 100);
  $('incoming-bar').style.width = percent.toFixed(1) + '%';
  $('incoming-percent').textContent = percent.toFixed(1) + '%';

  const now = Date.now();
  const elapsed = (now - incomingLastReceivedTime) / 1000;
  if (elapsed >= 0.5) {
    const speed = (incomingReceived - incomingLastReceivedBytes) / elapsed;
    $('incoming-speed').textContent = formatSpeed(speed);
    incomingLastReceivedTime = now;
    incomingLastReceivedBytes = incomingReceived;
  }
}

function handleFileEnd(msg) {
  if (!incomingMeta) return;

  log(`文件接收完成: ${incomingMeta.name}`);
  $('incoming-bar').style.width = '100%';
  $('incoming-percent').textContent = '100%';

  const blob = new Blob(incomingChunks, { type: incomingMeta.type });
  const url = URL.createObjectURL(blob);
  const link = $('download-link');
  link.href = url;
  link.download = incomingMeta.name;
  link.textContent = '下载 ' + incomingMeta.name;
  link.classList.remove('hidden');
  $('incoming-controls').classList.add('hidden');
  incomingPaused = false;

  incomingChunks = [];
  incomingMeta = null;
}

function handleCancel() {
  log('发送方已取消传输', 'warn');
  resetIncoming();
  $('no-incoming').classList.remove('hidden');
  $('incoming-box').classList.add('hidden');
  $('incoming-controls').classList.add('hidden');
  incomingPaused = false;
}

function handlePauseRequest() {
  if (!outgoingFile) return;
  outgoingPaused = true;
  $('outgoing-paused-badge').classList.remove('hidden');
  log('接收方请求暂停发送', 'warn');
}

function handleResumeRequest() {
  if (!outgoingFile) return;
  outgoingPaused = false;
  $('outgoing-paused-badge').classList.add('hidden');
  log('接收方请求恢复发送');
}

function requestPause() {
  if (!dataChannel || dataChannel.readyState !== 'open') return;
  try {
    dataChannel.send(JSON.stringify({ type: 'pause-request' }));
    incomingPaused = true;
    $('pause-receive-btn').classList.add('hidden');
    $('resume-receive-btn').classList.remove('hidden');
    log('已请求暂停发送方');
  } catch (e) {
    log('发送暂停请求失败: ' + e, 'error');
  }
}

function requestResume() {
  if (!dataChannel || dataChannel.readyState !== 'open') return;
  try {
    dataChannel.send(JSON.stringify({ type: 'resume-request' }));
    incomingPaused = false;
    $('pause-receive-btn').classList.remove('hidden');
    $('resume-receive-btn').classList.add('hidden');
    log('已请求恢复发送方');
  } catch (e) {
    log('发送恢复请求失败: ' + e, 'error');
  }
}

function resetIncoming() {
  incomingMeta = null;
  incomingChunks = [];
  incomingReceived = 0;
}

function sendFile(file) {
  if (!dataChannel || dataChannel.readyState !== 'open') {
    alert('数据通道未就绪，请等待对方连接');
    return;
  }

  outgoingFile = file;
  outgoingOffset = 0;
  outgoingPaused = false;
  outgoingCancelFlag = false;
  outgoingStartTime = Date.now();
  outgoingLastSentTime = Date.now();
  outgoingLastSentBytes = 0;

  $('outgoing-name').textContent = file.name;
  $('outgoing-size').textContent = formatBytes(file.size);
  $('outgoing-bar').style.width = '0%';
  $('outgoing-percent').textContent = '0%';
  $('outgoing-speed').textContent = '0 KB/s';
  $('outgoing-box').classList.remove('hidden');
  $('cancel-send-btn').classList.remove('hidden');
  $('outgoing-paused-badge').classList.add('hidden');

  log(`发送文件: ${file.name} (${formatBytes(file.size)})`);

  const infoMsg = JSON.stringify({
    type: 'file-info',
    name: file.name,
    size: file.size,
    type: file.type || 'application/octet-stream'
  });

  if (dataChannel.readyState === 'open') {
    dataChannel.send(infoMsg);
    setTimeout(sendNextChunk, 100);
  }
}

function sendNextChunk() {
  if (outgoingCancelFlag) {
    cancelSend();
    return;
  }

  if (outgoingPaused) {
    setTimeout(sendNextChunk, 50);
    return;
  }

  if (!dataChannel || dataChannel.readyState !== 'open') {
    log('数据通道未就绪，暂停发送', 'warn');
    setTimeout(sendNextChunk, 500);
    return;
  }

  if (dataChannel.bufferedAmount > BUFFERED_AMOUNT_HIGH) {
    outgoingPaused = true;
    setTimeout(() => {
      if (dataChannel && dataChannel.bufferedAmount < BUFFERED_AMOUNT_LOW) {
        outgoingPaused = false;
      }
      sendNextChunk();
    }, 50);
    return;
  }

  if (dataChannel.bufferedAmount > MAX_BUFFER_AMOUNT) {
    outgoingPaused = true;
    log('缓冲区已满，等待排空...', 'warn');
    setTimeout(() => {
      outgoingPaused = false;
      sendNextChunk();
    }, 200);
    return;
  }

  if (outgoingOffset >= outgoingFile.size) {
    finishSend();
    return;
  }

  const slice = outgoingFile.slice(outgoingOffset, outgoingOffset + CHUNK_SIZE);
  const reader = new FileReader();

  reader.onload = (e) => {
    if (outgoingCancelFlag) {
      cancelSend();
      return;
    }

    try {
      dataChannel.send(e.target.result);
    } catch (err) {
      log('发送分片失败: ' + err.message + '，重试...', 'warn');
      setTimeout(sendNextChunk, 100);
      return;
    }

    outgoingOffset += e.target.result.byteLength;

    const percent = Math.min(100, (outgoingOffset / outgoingFile.size) * 100);
    $('outgoing-bar').style.width = percent.toFixed(1) + '%';
    $('outgoing-percent').textContent = percent.toFixed(1) + '%';

    const now = Date.now();
    const elapsed = (now - outgoingLastSentTime) / 1000;
    if (elapsed >= 0.5) {
      const speed = (outgoingOffset - outgoingLastSentBytes) / elapsed;
      $('outgoing-speed').textContent = formatSpeed(speed);
      outgoingLastSentTime = now;
      outgoingLastSentBytes = outgoingOffset;
    }

    if (outgoingOffset < outgoingFile.size) {
      setTimeout(sendNextChunk, 0);
    } else {
      finishSend();
    }
  };

  reader.onerror = () => {
    log('读取文件分片失败', 'error');
    cancelSend();
  };

  reader.readAsArrayBuffer(slice);
}

function finishSend() {
  if (dataChannel && dataChannel.readyState === 'open') {
    const endMsg = JSON.stringify({ type: 'file-end', name: outgoingFile.name });
    try {
      dataChannel.send(endMsg);
    } catch (e) {
      log('发送结束消息失败: ' + e, 'warn');
    }
  }

  $('outgoing-bar').style.width = '100%';
  $('outgoing-percent').textContent = '100%';
  $('cancel-send-btn').classList.add('hidden');

  const totalTime = ((Date.now() - outgoingStartTime) / 1000).toFixed(1);
  log(`文件发送完成: ${outgoingFile.name} (耗时 ${totalTime}s)`);

  setTimeout(() => {
    $('outgoing-box').classList.add('hidden');
  }, 3000);
}

function cancelSend() {
  outgoingCancelFlag = true;
  if (dataChannel && dataChannel.readyState === 'open') {
    try {
      dataChannel.send(JSON.stringify({ type: 'cancel' }));
    } catch (e) {}
  }
  $('outgoing-box').classList.add('hidden');
  $('cancel-send-btn').classList.add('hidden');
  outgoingFile = null;
  outgoingOffset = 0;
  log('已取消发送', 'warn');
}

function setupFileUI() {
  const dropZone = $('drop-zone');
  const fileInput = $('file-input');
  const pickBtn = $('pick-file-btn');
  const cancelBtn = $('cancel-send-btn');

  pickBtn.addEventListener('click', () => fileInput.click());

  fileInput.addEventListener('change', (e) => {
    if (e.target.files[0]) {
      sendFile(e.target.files[0]);
    }
  });

  ['dragenter', 'dragover'].forEach((evt) => {
    dropZone.addEventListener(evt, (e) => {
      e.preventDefault();
      e.stopPropagation();
      dropZone.classList.add('dragover');
    });
  });

  ['dragleave', 'drop'].forEach((evt) => {
    dropZone.addEventListener(evt, (e) => {
      e.preventDefault();
      e.stopPropagation();
      dropZone.classList.remove('dragover');
    });
  });

  dropZone.addEventListener('drop', (e) => {
    if (e.dataTransfer.files[0]) {
      sendFile(e.dataTransfer.files[0]);
    }
  });

  cancelBtn.addEventListener('click', () => {
    outgoingCancelFlag = true;
    cancelSend();
  });

  $('pause-receive-btn').addEventListener('click', requestPause);
  $('resume-receive-btn').addEventListener('click', requestResume);
}

$('join-btn').addEventListener('click', joinRoom);
$('room-input').addEventListener('keypress', (e) => {
  if (e.key === 'Enter') joinRoom();
});
$('name-input').addEventListener('keypress', (e) => {
  if (e.key === 'Enter') joinRoom();
});

setupFileUI();

const DOCUMENT_ID_REGEX = new RegExp("\/p\/[0-9A-F]{64}", "gi");

const url = new URL(window.location.href);

function getDocumentId() {
  const result = DOCUMENT_ID_REGEX.exec(url.pathname);

  if (result && result.length === 1) {
    const documentId = result[0].replace("/p/", "");
    return documentId;
  }

  return null;
}

function encodeMessage(payload) {
  return new Blob([JSON.stringify(payload, null, 2)], {
    type: "application/json",
  });
}

function init(documentId) {
  const quill = new Quill("#editor", {
    theme: "snow",
    formats: [],
    modules: {
      toolbar: false,
    },
  });

  quill.disable();

  quill.on("text-change", (delta, oldDelta, source) => {
    if (source === "user") {
      onTextChange(delta);
    }
  });

  const socket = new WebSocket(`ws://${url.host}/ws/${documentId}`);

  socket.addEventListener("open", function (event) {
    console.log("connected to websocket");
  });

  socket.addEventListener("message", function (event) {
    const reader = new FileReader();
    reader.onload = (event) => {
      const data = JSON.parse(event.target.result);
      onMessage(data);
    };
    reader.readAsText(event.data);
  });

  function onMessage(message) {
    if (message.type === "Ready") {
      quill.enable();
    } else if (message.type === "Text") {
      const { text } = message.data;
      quill.setText(text);
    } else if (message.type === "TextInserted") {
      const { pos, text } = message.data;
      quill.insertText(pos, text);
    } else if (message.type === "RangeDeleted") {
      const { start, end } = message.data;
      quill.deleteText(start, end - start);
    }
  }

  function onTextChange(delta) {
    const position = delta.ops[0].retain;
    if (delta.ops[1].delete) {
      socket.send(
        encodeMessage({
          type: "DeleteRange",
          data: {
            start: position,
            end: position + delta.ops[1].delete,
          },
        }),
      );
    } else if (delta.ops[1].insert) {
      socket.send(
        encodeMessage({
          type: "InsertText",
          data: {
            pos: position - 1,
            text: delta.ops[1].insert,
          },
        }),
      );
    }
  }
}

const documentId = getDocumentId();
if (documentId) {
  init(documentId);
}

# api-to-ginga

API simples com contador **em memória** (reinicia ao parar o servidor).

## Rotas

- `POST /hit`: soma +1 e retorna o total atual
- `GET /count`: retorna quantas vezes foi chamado

## Como rodar

```bash
npm install
npm run dev
```

Se a porta `3000` já estiver em uso, rode em outra porta:

```powershell
$env:PORT=3002
npm run dev
```

Depois teste (no PowerShell, use `curl.exe`):

```bash
curl.exe -X POST http://localhost:3000/hit
curl.exe http://localhost:3000/count
```

## Observação

O contador fica apenas na memória do processo. Se você reiniciar o servidor, volta para 0.


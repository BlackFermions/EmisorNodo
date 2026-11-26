# EmisorNodo

Envía a la central, en tiempo real, lo que CamDetector detecta en el sitio:
alarmas, veredictos, personas que entran y salen, estado del nodo y de la cámara.

Corre en la misma Raspberry Pi que CamDetector, como un servicio aparte. Si el
emisor o internet fallan, CamDetector sigue detectando y guardando. Lo no
enviado espera en la base del nodo y sale al volver la conexión.

```
Raspberry Pi del sitio
┌───────────────────────────────────────────────┐
│ CamDetector ──► data/camdetector.db ──► EmisorNodo ──── MQTT + TLS, puerto 8883 ───► central
│ (detecta)       (cola de envío)         (envía)       conexión saliente: no se abren puertos en el router
└───────────────────────────────────────────────┘
```

## Qué sale del sitio

| Sale | No sale |
|---|---|
| Eventos al momento: inicio de alarma, veredicto, persona entró / salió, cámara conectada / desconectada | Vídeo |
| Filas completas de la base (alarmas, personas, sesiones, configuración de la cámara) | Fotos y recortes de rostros |
| Estado del nodo cada 10 s y conciliación cada 5 min | Galería de rostros, contraseña de la cámara |

**Atención:** si el reconocimiento facial está encendido, también salen el
estado del rostro (identificada / desconocida) y el **nombre** de la persona
identificada (`persona_track.identidad`, `rostro_intento`). Está pendiente
decidir si la central debe recibir nombres o un seudónimo.

## Qué se necesita

- **CamDetector instalado** en la Pi (ver su `raspberry/README.md`), en
  `~/CamDetector`. El emisor lee `../CamDetector/data/camdetector.db`.
- **Un ID y un certificado para esta Pi**, por ejemplo `piloto-02`. Cada Pi
  tiene el suyo y el ID debe ser el nombre (CN) del certificado: el broker solo
  le deja publicar en su propio canal. Los genera quien guarda la CA, en su PC
  (`crear_piloto.sh piloto-02` del proyecto de la central), y entrega tres
  archivos: `ca.crt`, `piloto-02.crt` y `piloto-02.key`.
- Internet con salida al puerto **8883**.

## Instalación

### 1. Bajar el proyecto (en la Pi)

Junto a CamDetector:

```bash
cd ~
git clone https://github.com/BlackFermions/EmisorNodo.git
```

Deben quedar `~/CamDetector` y `~/EmisorNodo`, uno al lado del otro.

### 2. Copiar el certificado (desde el PC que tiene los archivos)

Con PowerShell, en la carpeta donde están los tres archivos:

```powershell
scp ca.crt        usuario@camdetector-sala.local:EmisorNodo/certs/ca.crt
scp piloto-02.crt usuario@camdetector-sala.local:EmisorNodo/certs/nodo.crt
scp piloto-02.key usuario@camdetector-sala.local:EmisorNodo/certs/nodo.key
```

Se renombran a `nodo.crt` y `nodo.key`: así la configuración es igual en todas
las Pi y solo cambia el ID.

### 3. Instalar (en la Pi)

```bash
cd ~/EmisorNodo
bash instalar.sh --nodo piloto-02 --servicio
```

Tarda menos de un minuto. El instalador:

1. crea el entorno `.venv` e instala `paho-mqtt`;
2. crea `emisor.toml` con el ID del nodo;
3. deja la clave del certificado con permisos 600;
4. comprueba que el certificado sea de ese ID y que el puerto 8883 de la central responda;
5. instala y arranca el servicio `camdetector-emisor`.

Si falta algo (certificado, ID), lo dice y deja el servicio habilitado pero sin
arrancar. Se corrige y se arranca con `sudo systemctl start camdetector-emisor`.

### 4. Comprobar

```bash
sudo systemctl status camdetector-emisor      # "active (running)"
tail -f logs/emisor.log                       # Ctrl+C para salir
```

En el registro debe aparecer:

```
... base de CamDetector: .../camdetector.db (esquema v4; instancia ...; tablas: ...)
... conectado a datosseguridad.stpingenieria.com.pe:8883
```

La primera vez envía todo el historial de la base y luego cada hecho al momento.
Para confirmarlo, pedir a la central que vea el nodo «en línea» y caminar frente
a la cámara.

## Uso diario

| Qué | Comando |
|---|---|
| Estado | `sudo systemctl status camdetector-emisor` |
| Registro | `tail -f logs/emisor.log` (rota solo: 5 archivos de 5 MB) |
| Errores al arrancar | `journalctl -u camdetector-emisor -n 50` |
| Revisar configuración y certificado | `bash ejecutar.sh --comprobar` |
| Reiniciar tras cambiar `emisor.toml` | `sudo systemctl restart camdetector-emisor` |
| Actualizar | `git pull && bash instalar.sh && sudo systemctl restart camdetector-emisor` |

## Configuración

`emisor.toml` (se crea desde `emisor.example.toml`; no se sube a git):

| Sección | Clave | Para qué |
|---|---|---|
| `[nodo]` | `id` | ID del nodo = nombre del certificado |
| | `base` | Base de CamDetector (relativa a esta carpeta) |
| `[central]` | `broker`, `puerto` | Dónde enviar |
| `[certificados]` | `ca`, `nodo`, `clave` | Archivos de `certs/` |
| `[envio]` | `intervalo_s`, `latido_s`, `keepalive_s`, `lote` | Ritmo de envío; no hace falta cambiarlos |
| `[registro]` | `archivo`, `espera_hora_s` | Registro y espera de la hora al encender |

**La hora:** la Pi no tiene pila de reloj. Al encender, el emisor espera hasta
2 minutos a que la hora se sincronice por internet. Con la hora mal, TLS
rechazaría el certificado y las horas enviadas saldrían mal.

## Varias Pi

Cada Pi necesita **su propio ID y certificado**. Dos Pi con el mismo se
expulsan una a la otra del broker sin parar, y sus datos se mezclan.

Si se clona el disco de una Pi ya instalada, la copia debe salir sin
identidad ni datos. Antes de crear la imagen maestra, en la Pi de origen:

```bash
sudo systemctl stop camdetector camdetector-emisor
rm -f ~/EmisorNodo/certs/nodo.* ~/EmisorNodo/emisor.toml
rm -rf ~/CamDetector/data ~/CamDetector/capturas ~/CamDetector/logs ~/EmisorNodo/logs
rm -f ~/CamDetector/claves.txt
```

En cada copia: copiar su certificado (paso 2) y ejecutar
`bash instalar.sh --nodo <su-id> --servicio`.

La base de CamDetector lleva un ID de instancia (tabla `sync_identidad`), que
se crea solo la primera vez. Por eso una base copiada de otra Pi no debe
reutilizarse.

## Qué cambia en la base de CamDetector

CamDetector no se modifica. El emisor agrega a `camdetector.db`:

- dos tablas propias, `sync_enviado` y `sync_identidad`;
- un índice de pendientes por tabla;
- la fecha en la columna `enviado`, que CamDetector ya trae para esto.

Para deshacerlo: detener el emisor y ejecutar `DROP TABLE sync_enviado;` y
`UPDATE <tabla> SET enviado=NULL;` en cada tabla. No borrar `sync_identidad`
si la base se va a seguir usando con la misma central.

## Desarrollo

```bash
python -m unittest discover -s tests
```

Las pruebas no necesitan red: usan un broker simulado y una base temporal.

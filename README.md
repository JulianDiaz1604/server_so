# Servidor Web con Cache Paginada en RAM

**Universidad Catolica de Oriente - Sistemas Operacionales - Semestre 1-2026**

Servidor HTTP escrito en C que atiende solicitudes GET usando sockets TCP, con un sistema de cache en RAM basado en paginas de tamano fijo, deduplicacion de contenido, eviccion automatica y concurrencia protegida por semaforos POSIX.

---

## Compilacion y ejecucion

```bash
gcc -o server_quiz3 server_quiz3.c -lpthread -Wall
./server_quiz3
```

El servidor inicia en `http://localhost:8080`. Se detiene con `Ctrl+C`.

> Los archivos `.html` deben estar en el mismo directorio desde el cual se ejecuta el servidor.

---

## Estructura del proyecto

| Archivo | Descripcion |
|---|---|
| `server_quiz3.c` | Codigo fuente del servidor |
| `contacto.html` | Pagina de ejemplo (recurso `/contacto`) |
| `servicios.html` | Pagina de ejemplo (recurso `/servicios`) |
| `duplicado.html` | Archivo con contenido identico a otro para demostrar deduplicacion |

---

## Rutas disponibles

| Ruta | Comportamiento |
|---|---|
| `/` | Pagina principal con descripcion del servidor |
| `/admin` | Panel de administracion con estadisticas en tiempo real |
| `/contacto` | Sirve `contacto.html` desde cache o disco |
| `/servicios` | Sirve `servicios.html` desde cache o disco |
| `/<recurso>` | Busca `<recurso>.html` primero en RAM, luego en disco |

---

## Requisitos del Quiz 2 (base del servidor)

El Quiz 2 solicito construir un servidor HTTP basico sobre sockets TCP:

1. **Atender solicitudes HTTP/1.1 via GET** - El servidor parsea la linea de solicitud HTTP y extrae la ruta pedida (`extract_path`).
2. **Servir el recurso raiz `/`** - La funcion `send_index_page` genera la pagina principal con HTML+CSS+JS.
3. **Una conexion por solicitud** - Cada conexion se cierra con `close(connfd)` despues de enviar la respuesta.
4. **Respuestas en HTTP/1.1** - Se construyen con status line, headers (`Content-Type`, `Content-Length`, `Connection: close`) y body HTML.
5. **Contenido libre (CSS, JS)** - Las paginas usan estilos CSS embebidos y JavaScript (reloj en tiempo real en la pagina principal).
6. **Ejecucion indefinida** - El bucle `while(1)` en `main` acepta conexiones sin parar; se termina con `Ctrl+C`.

---

## Requisitos del Quiz 3 (cache paginada y concurrencia)

### 1. Carga de archivos .html en RAM con paginas de tamano fijo

Al arrancar, `load_all_html_files()` escanea el directorio actual y carga todos los `.html` en memoria.

- El contenido se divide en **segmentos de tamano fijo** (`PAGE_SIZE = 4096 bytes`, configurable en el `#define`).
- Un archivo puede ocupar multiples segmentos si su tamano excede `PAGE_SIZE`.
- **Deduplicacion**: la funcion `find_or_alloc_page` calcula un hash (djb2) de cada segmento y lo compara con los existentes. Si encuentra uno identico (mismo hash, mismo tamano, mismo contenido byte a byte), reutiliza esa pagina incrementando su `ref_count` en lugar de asignar una nueva.

### 2. Servir recursos desde RAM (GET /recurso -> recurso.html)

Cuando llega `GET /contacto`, el servidor:
1. Busca `"contacto"` en el arreglo de cache (`find_in_cache`).
2. Si lo encuentra y esta cargado (`loaded == 1`), reconstruye el contenido desde las paginas (`reconstruct_content`) y lo envia al cliente.
3. Actualiza `last_access` con la marca de tiempo actual (necesario para la eviccion del punto 5).

### 3. Carga dinamica desde disco

Si el recurso no esta en cache o fue descargado previamente:
1. Verifica si existe el archivo `recurso.html` en disco (`access(filename, R_OK)`).
2. Si existe, lo registra en cache (`register_file`) cargandolo en paginas de memoria.
3. Lo sirve desde RAM.
4. Si no existe en disco tampoco, retorna HTTP 404.

### 4. Ruta /admin con estadisticas protegidas por semaforos

`GET /admin` muestra:
- **Conexiones historicas totales** (`total_connections`)
- **Conexiones concurrentes en el momento** (`concurrent_connections`)
- Estado de la memoria paginada (paginas activas, bytes en RAM, paginas libres)
- Tabla de archivos en cache con estado de carga y paginas compartidas

Los contadores se protegen con un **semaforo POSIX nombrado** (`/ws_stats`) usando `sem_wait`/`sem_post` para evitar condiciones de carrera entre los hilos que atienden clientes.

### 5. Hilo evictor con semaforos POSIX

Un hilo dedicado (`evictor_thread`) revisa cada 5 segundos todos los archivos en cache:
- Si un archivo lleva mas de **30 segundos sin ser accedido** (`last_access`), descarga su contenido de RAM llamando a `release_pages`.
- Usa `sem_trywait` sobre el semaforo de cada entrada de cache: si un hilo cliente esta leyendo ese archivo, el evictor **no lo descarga** (evita conflictos de lectura/escritura).
- Al descargar, las paginas cuyo `ref_count` llega a 0 quedan libres para reutilizarse.

---

## Mecanismos de sincronizacion

| Mecanismo | Protege | Tipo |
|---|---|---|
| `stats_sem` | `total_connections`, `concurrent_connections` | Semaforo POSIX nombrado |
| `cache[i].sem` | Estructura de cada archivo en cache (lectura vs eviccion) | Semaforo POSIX nombrado (uno por archivo) |
| `cache_mutex` | Pool de paginas y arreglo de cache (modificaciones estructurales) | Mutex pthread |

---

## Parametros configurables

Definidos como `#define` al inicio de `server_quiz3.c`:

| Parametro | Valor por defecto | Descripcion |
|---|---|---|
| `PAGE_SIZE` | 4096 | Tamano en bytes de cada segmento/pagina de memoria |
| `MAX_PAGES` | 2048 | Numero maximo de paginas en el pool |
| `MAX_CACHED_FILES` | 128 | Numero maximo de archivos en cache |
| `EVICTION_TIMEOUT` | 30 | Segundos sin acceso antes de descargar de RAM |
| `EVICTION_INTERVAL` | 5 | Intervalo en segundos entre revisiones del evictor |
| `PORT` | 8080 | Puerto TCP del servidor |

---

## Flujo general de una solicitud

```
Cliente (navegador)
    |
    | GET /contacto HTTP/1.1
    v
Socket TCP (accept)
    |
    v
Hilo nuevo (pthread_create)
    |
    +-- sem_wait(stats_sem) -> incrementar contadores -> sem_post(stats_sem)
    |
    +-- Extraer ruta del request
    |
    +-- /contacto ?
    |     |
    |     +-- Buscar "contacto" en cache
    |     |     |
    |     |     +-- Encontrado y cargado? -> sem_wait(entry->sem) -> leer de RAM -> sem_post
    |     |     |
    |     |     +-- Encontrado pero descargado? -> recargar desde disco -> servir
    |     |     |
    |     |     +-- No encontrado? -> buscar contacto.html en disco -> cargar en cache -> servir
    |     |     |
    |     |     +-- No existe? -> 404
    |     |
    |     +-- Enviar respuesta HTTP/1.1
    |
    +-- close(connfd)
    |
    +-- sem_wait(stats_sem) -> decrementar concurrentes -> sem_post(stats_sem)
```

---

## Debilidades del paradigma cliente-servidor sobre sockets TCP

### 1. Bloqueo por conexion (un hilo por cliente)

- **Problema**: Crear un hilo por cada conexion consume recursos; con muchos clientes simultaneos el servidor se satura.
- **Solucion**: Usar multiplexacion de E/S con `epoll`/`kqueue` o un pool de hilos fijo.
- **Ventajas**: Maneja miles de conexiones con pocos hilos.
- **Desventajas**: Mayor complejidad en el codigo; manejo de estados asincrono.
- **Limitaciones**: Sigue limitado por el ancho de banda y los file descriptors del sistema operativo.

### 2. Sin cifrado ni autenticacion

- **Problema**: Los datos viajan en texto plano; cualquiera en la red puede interceptarlos.
- **Solucion**: Implementar TLS (HTTPS) usando bibliotecas como OpenSSL.
- **Ventajas**: Confidencialidad e integridad de los datos en transito.
- **Desventajas**: Overhead de CPU por cifrado/descifrado; complejidad de gestion de certificados.
- **Limitaciones**: No protege contra vulnerabilidades en la logica de la aplicacion.

### 3. Overhead del handshake TCP por solicitud

- **Problema**: Cada solicitud HTTP abre y cierra una conexion TCP (3-way handshake + 4-way teardown), lo cual agrega latencia.
- **Solucion**: Usar conexiones persistentes (HTTP Keep-Alive) o HTTP/2 con multiplexacion de streams.
- **Ventajas**: Reduce latencia y uso de puertos efimeros.
- **Desventajas**: Requiere gestionar timeouts y limites de conexiones abiertas simultaneas.
- **Limitaciones**: Las conexiones persistentes consumen memoria mientras permanecen abiertas.

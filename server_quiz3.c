/*
 * =====================================================================
 * Servidor Web con Cache Paginada en RAM
 * Quiz 3 - Sistemas Operacionales - UCO - Semestre 1-2026
 *
 * Funcionalidades:
 *   1. Carga archivos .html en RAM al iniciar, usando segmentos (paginas)
 *      de tamano fijo configurable con deduplicacion de contenido.
 *   2. Sirve recursos desde RAM (GET /recurso -> recurso.html).
 *   3. Si no esta en RAM, busca en disco, lo carga y lo sirve.
 *   4. Ruta /admin con estadisticas protegidas por semaforos POSIX.
 *   5. Hilo evictor descarga de RAM contenido sin uso por 30 segundos.
 *   6. Atencion multi-hilo con pthreads.
 *
 * Compilar: gcc -o server_quiz3 server_quiz3.c -lpthread -Wall
 * Ejecutar: ./server_quiz3
 * =====================================================================
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <pthread.h>
#include <semaphore.h>
#include <dirent.h>
#include <time.h>
#include <fcntl.h>
#include <signal.h>

#define BUFFER_SIZE 8192
#define PORT 8080
#define SA struct sockaddr

/* ================================================================
   CONFIGURACION - El tamano de pagina es configurable aqui
   ================================================================ */
#define PAGE_SIZE          4096   // Tamano fijo de cada segmento/pagina (configurable)
#define MAX_PAGES          2048   // Maximo de paginas en el pool de memoria
#define MAX_CACHED_FILES   128    // Maximo de archivos en cache
#define MAX_PAGES_PER_FILE 256    // Maximo de paginas por archivo
#define EVICTION_TIMEOUT   30     // Segundos sin acceso antes de descargar de RAM
#define EVICTION_INTERVAL  5      // Intervalo de revision del hilo evictor

/* ================================================================
   ESTRUCTURAS DE DATOS
   ================================================================ */

// Pagina/segmento de memoria de tamano fijo
typedef struct {
    char data[PAGE_SIZE];       // Contenido del segmento
    int used_bytes;             // Bytes efectivamente usados
    int ref_count;              // Cuantos archivos referencian esta pagina (deduplicacion)
    unsigned long hash;         // Hash del contenido para busqueda rapida
    int active;                 // 1 = en uso, 0 = libre
} Page;

// Entrada de archivo cacheado en memoria
typedef struct {
    char resource[256];                     // Nombre del recurso (sin .html)
    char filename[512];                     // Nombre completo del archivo
    int page_indices[MAX_PAGES_PER_FILE];   // Indices de paginas en el pool
    int num_pages;                          // Numero de paginas usadas
    int total_size;                         // Tamano total del contenido en bytes
    time_t last_access;                     // Marca de tiempo del ultimo acceso
    int loaded;                             // 1 = contenido cargado en RAM
    sem_t *sem;                             // Semaforo POSIX para proteger esta entrada
    char sem_name[64];                      // Nombre del semaforo nombrado
} CacheEntry;

/* ================================================================
   VARIABLES GLOBALES
   ================================================================ */

// Pool de paginas de memoria (simula la memoria paginada)
Page page_pool[MAX_PAGES];

// Cache de archivos
CacheEntry cache[MAX_CACHED_FILES];
int cache_count = 0;

// Mutex para proteger modificaciones a la estructura del cache y page_pool
pthread_mutex_t cache_mutex = PTHREAD_MUTEX_INITIALIZER;

// Estadisticas de conexiones
long total_connections = 0;        // Total historico de conexiones
int concurrent_connections = 0;    // Conexiones concurrentes en este momento

// Semaforo POSIX para proteger los contadores de conexiones
// Evita condiciones de carrera entre los hilos de ejecucion
sem_t *stats_sem;

// PID del servidor (para generar nombres unicos de semaforos)
pid_t server_pid;

// File descriptor del socket del servidor (para limpieza)
int server_sockfd = -1;

/* ================================================================
   FUNCION HASH - djb2 para deduplicacion de paginas
   Permite identificar segmentos con contenido identico
   ================================================================ */
unsigned long djb2_hash(const char *data, int len) {
    unsigned long hash = 5381;
    for (int i = 0; i < len; i++)
        hash = ((hash << 5) + hash) + (unsigned char)data[i];
    return hash;
}

/* ================================================================
   GESTION DEL POOL DE PAGINAS
   ================================================================ */

// Inicializar todas las paginas como libres
void init_page_pool(void) {
    memset(page_pool, 0, sizeof(page_pool));
}

// Buscar una pagina existente con contenido identico (deduplicacion)
// o asignar una nueva pagina libre.
// DEBE llamarse con cache_mutex bloqueado.
int find_or_alloc_page(const char *data, int len) {
    unsigned long h = djb2_hash(data, len);

    // 1) Deduplicacion: buscar pagina existente con mismo contenido
    for (int i = 0; i < MAX_PAGES; i++) {
        if (page_pool[i].active && page_pool[i].hash == h &&
            page_pool[i].used_bytes == len &&
            memcmp(page_pool[i].data, data, len) == 0) {
            // Pagina duplicada encontrada: solo incrementar referencia
            page_pool[i].ref_count++;
            return i;
        }
    }

    // 2) No hay duplicado: asignar una pagina libre
    for (int i = 0; i < MAX_PAGES; i++) {
        if (!page_pool[i].active) {
            memcpy(page_pool[i].data, data, len);
            page_pool[i].used_bytes = len;
            page_pool[i].hash = h;
            page_pool[i].ref_count = 1;
            page_pool[i].active = 1;
            return i;
        }
    }

    return -1; // Pool lleno
}

// Liberar las paginas asociadas a un archivo.
// Decrementa ref_count; si llega a 0, la pagina queda libre.
// DEBE llamarse con cache_mutex bloqueado.
void release_pages(CacheEntry *e) {
    for (int i = 0; i < e->num_pages; i++) {
        int idx = e->page_indices[i];
        if (idx >= 0 && idx < MAX_PAGES) {
            page_pool[idx].ref_count--;
            if (page_pool[idx].ref_count <= 0) {
                page_pool[idx].active = 0;
                page_pool[idx].ref_count = 0;
            }
        }
    }
    e->num_pages = 0;
    e->total_size = 0;
    e->loaded = 0;
}

/* ================================================================
   CARGA DE ARCHIVOS EN PAGINAS DE MEMORIA
   ================================================================ */

// Cargar el contenido de un archivo en segmentos de tamano fijo.
// DEBE llamarse con cache_mutex bloqueado.
int load_file_content(CacheEntry *e) {
    FILE *fp = fopen(e->filename, "r");
    if (!fp) return -1;

    // Obtener tamano del archivo
    fseek(fp, 0, SEEK_END);
    long fsize = ftell(fp);
    fseek(fp, 0, SEEK_SET);
    if (fsize <= 0) { fclose(fp); return -1; }

    // Leer contenido completo del archivo
    char *buf = malloc(fsize + 1);
    if (!buf) { fclose(fp); return -1; }
    size_t nread = fread(buf, 1, fsize, fp);
    fclose(fp);
    buf[nread] = '\0';

    // Dividir en paginas de tamano fijo (PAGE_SIZE)
    // Un archivo puede quedar en mas de un segmento
    e->num_pages = 0;
    e->total_size = (int)nread;

    int off = 0;
    while (off < (int)nread && e->num_pages < MAX_PAGES_PER_FILE) {
        int chunk = ((int)nread - off > PAGE_SIZE) ? PAGE_SIZE : (int)nread - off;

        // find_or_alloc_page implementa la deduplicacion:
        // si ya existe una pagina con este contenido, la reutiliza
        int pidx = find_or_alloc_page(buf + off, chunk);
        if (pidx < 0) {
            fprintf(stderr, "Error: pool de paginas lleno\n");
            free(buf);
            return -1;
        }

        e->page_indices[e->num_pages++] = pidx;
        off += chunk;
    }

    e->loaded = 1;
    e->last_access = time(NULL);
    free(buf);

    printf("  [Cache] '%s' cargado: %d bytes en %d pagina(s) de %d bytes\n",
           e->filename, e->total_size, e->num_pages, PAGE_SIZE);
    return 0;
}

// Registrar un nuevo archivo en el cache (crear entrada + cargar contenido).
// DEBE llamarse con cache_mutex bloqueado.
int register_file(const char *filename) {
    if (cache_count >= MAX_CACHED_FILES) return -1;

    CacheEntry *e = &cache[cache_count];
    memset(e, 0, sizeof(CacheEntry));

    strncpy(e->filename, filename, sizeof(e->filename) - 1);

    // Extraer nombre de recurso (quitar extension .html)
    strncpy(e->resource, filename, sizeof(e->resource) - 1);
    char *dot = strstr(e->resource, ".html");
    if (dot) *dot = '\0';

    // Crear semaforo POSIX nombrado para esta entrada de cache
    // Se usa un semaforo por cada estructura de contenido (requisito 5)
    snprintf(e->sem_name, sizeof(e->sem_name), "/ws%d_%d", (int)server_pid, cache_count);
    sem_unlink(e->sem_name);  // Limpiar si existe de ejecucion anterior
    e->sem = sem_open(e->sem_name, O_CREAT | O_EXCL, 0644, 1);
    if (e->sem == SEM_FAILED) {
        perror("sem_open file entry");
        return -1;
    }

    // Cargar contenido en paginas de memoria
    if (load_file_content(e) < 0) {
        sem_close(e->sem);
        sem_unlink(e->sem_name);
        return -1;
    }

    cache_count++;
    return 0;
}

// Escanear el directorio actual (./) y cargar todos los archivos .html
void load_all_html_files(void) {
    DIR *dir = opendir(".");
    if (!dir) { perror("opendir"); return; }

    printf("\n========================================\n");
    printf(" Cargando archivos .html en memoria RAM\n");
    printf(" Tamano de pagina: %d bytes\n", PAGE_SIZE);
    printf("========================================\n");

    struct dirent *ent;
    pthread_mutex_lock(&cache_mutex);
    while ((ent = readdir(dir)) != NULL) {
        int len = strlen(ent->d_name);
        if (len > 5 && strcmp(ent->d_name + len - 5, ".html") == 0) {
            register_file(ent->d_name);
        }
    }
    pthread_mutex_unlock(&cache_mutex);
    closedir(dir);

    printf("========================================\n");
    printf(" %d archivo(s) cargados en cache\n", cache_count);
    printf("========================================\n\n");
}

/* ================================================================
   RECONSTRUCCION DE CONTENIDO DESDE PAGINAS
   Ensambla el contenido original a partir de los segmentos
   ================================================================ */
char *reconstruct_content(CacheEntry *e, int *out_size) {
    if (!e->loaded || e->total_size <= 0) return NULL;

    char *content = malloc(e->total_size + 1);
    if (!content) return NULL;

    int off = 0;
    for (int i = 0; i < e->num_pages; i++) {
        int idx = e->page_indices[i];
        memcpy(content + off, page_pool[idx].data, page_pool[idx].used_bytes);
        off += page_pool[idx].used_bytes;
    }
    content[off] = '\0';
    *out_size = off;
    return content;
}

/* ================================================================
   BUSQUEDA EN CACHE POR NOMBRE DE RECURSO
   ================================================================ */
int find_in_cache(const char *resource) {
    for (int i = 0; i < cache_count; i++) {
        if (strcmp(cache[i].resource, resource) == 0)
            return i;
    }
    return -1;
}

/* ================================================================
   RESPUESTAS HTTP
   ================================================================ */

// Enviar una respuesta HTTP completa
void http_send(int fd, const char *status, const char *body, int body_len) {
    char hdr[512];
    int hlen = snprintf(hdr, sizeof(hdr),
        "%s\r\n"
        "Content-Type: text/html; charset=UTF-8\r\n"
        "Content-Length: %d\r\n"
        "Connection: close\r\n"
        "\r\n",
        status, body_len);
    write(fd, hdr, hlen);
    write(fd, body, body_len);
}

// Enviar respuesta HTTP con datos de longitud conocida (permite body grandes)
void http_send_data(int fd, const char *status, const char *body, int body_len) {
    char hdr[512];
    int hlen = snprintf(hdr, sizeof(hdr),
        "%s\r\n"
        "Content-Type: text/html; charset=UTF-8\r\n"
        "Content-Length: %d\r\n"
        "Connection: close\r\n"
        "\r\n",
        status, body_len);
    write(fd, hdr, hlen);

    // Escribir body en chunks para archivos grandes
    int sent = 0;
    while (sent < body_len) {
        int n = write(fd, body + sent, body_len - sent);
        if (n <= 0) break;
        sent += n;
    }
}

/* ================================================================
   PAGINA PRINCIPAL (/)
   ================================================================ */
void send_index_page(int fd) {
    char *body =
        "<!DOCTYPE html><html lang='es'><head><meta charset='UTF-8'>"
        "<meta name='viewport' content='width=device-width, initial-scale=1.0'>"
        "<title>UCO Server - Quiz 3</title>"
        "<style>"
        "*{margin:0;padding:0;box-sizing:border-box;}"
        "body{font-family:'Segoe UI',sans-serif;background:linear-gradient(135deg,#1a1a2e,#16213e,#0f3460);color:#e0e0e0;min-height:100vh;}"
        "header{background:rgba(0,0,0,.3);padding:20px;text-align:center;border-bottom:2px solid #e94560;}"
        "h1{color:#e94560;font-size:2em;}header p{color:#aaa;margin-top:5px;}"
        ".c{max-width:900px;margin:30px auto;padding:0 20px;}"
        ".card{background:rgba(255,255,255,.05);border:1px solid rgba(255,255,255,.1);border-radius:12px;padding:25px;margin-bottom:20px;}"
        ".card h2{color:#e94560;margin-bottom:10px;font-size:1.3em;}"
        "p,li{line-height:1.7;color:#ccc;}ul{padding-left:20px;}li{margin-bottom:6px;}"
        "a{color:#e94560;text-decoration:none;}a:hover{text-decoration:underline;}"
        "code{background:rgba(255,255,255,.1);padding:2px 6px;border-radius:4px;font-size:.95em;}"
        "footer{text-align:center;padding:20px;color:#555;border-top:1px solid rgba(255,255,255,.05);margin-top:30px;}"
        "#clock{font-size:1.4em;color:#e94560;font-weight:bold;}"
        "</style></head><body>"
        "<header><h1>Universidad Catolica de Oriente</h1>"
        "<p>Servidor Web con Cache Paginada - Quiz 3 Sistemas Operacionales</p></header>"
        "<div class='c'>"
        "<div class='card'><h2>Servidor Web con Memoria Paginada</h2>"
        "<p>Este servidor implementa un sistema de cache en RAM basado en <strong>paginas de tamano fijo</strong>. "
        "Al arrancar, lee todos los archivos <code>.html</code> del directorio y los carga en segmentos de memoria. "
        "Los archivos con contenido identico comparten los mismos segmentos (deduplicacion).</p></div>"
        "<div class='card'><h2>Caracteristicas implementadas</h2><ul>"
        "<li><strong>Cache paginada:</strong> archivos almacenados en segmentos de tamano fijo configurable</li>"
        "<li><strong>Deduplicacion:</strong> segmentos con contenido identico no se repiten en memoria</li>"
        "<li><strong>Carga dinamica:</strong> si un recurso no esta en RAM, se busca en disco y se carga</li>"
        "<li><strong>Hilo evictor:</strong> descarga de RAM contenido sin acceso por 30 segundos</li>"
        "<li><strong>Multi-hilo:</strong> cada cliente se atiende en un hilo independiente (pthreads)</li>"
        "<li><strong>Semaforos POSIX:</strong> protegen contadores y estructuras contra condiciones de carrera</li></ul></div>"
        "<div class='card'><h2>Reloj en tiempo real</h2><p id='clock'>Cargando...</p></div>"
        "<div class='card'><h2>Rutas del servidor</h2><ul>"
        "<li><a href='/'>/</a> - Esta pagina principal</li>"
        "<li><a href='/admin'>/admin</a> - Panel de administracion (estadisticas)</li>"
        "<li><code>/nombre</code> - Sirve el archivo <code>nombre.html</code> desde cache o disco</li></ul></div>"
        "</div>"
        "<footer>Quiz 3 - Sistemas Operacionales - UCO - Semestre 1-2026</footer>"
        "<script>"
        "function u(){document.getElementById('clock').textContent=new Date().toLocaleString('es-CO');}"
        "setInterval(u,1000);u();"
        "</script></body></html>";
    http_send(fd, "HTTP/1.1 200 OK", body, strlen(body));
}

/* ================================================================
   PAGINA /admin - Estadisticas del servidor
   Usa semaforo POSIX para leer contadores de forma segura
   ================================================================ */
void send_admin_page(int fd) {
    // Leer contadores protegidos por el semaforo POSIX
    sem_wait(stats_sem);
    long hist = total_connections;
    int conc = concurrent_connections;
    sem_post(stats_sem);

    // Contar paginas activas y memoria usada
    int active_pages = 0, used_bytes = 0;
    pthread_mutex_lock(&cache_mutex);
    for (int i = 0; i < MAX_PAGES; i++) {
        if (page_pool[i].active) {
            active_pages++;
            used_bytes += page_pool[i].used_bytes;
        }
    }

    // Construir tabla de archivos en cache
    char rows[8192] = "";
    int rpos = 0;
    time_t now = time(NULL);
    for (int i = 0; i < cache_count; i++) {
        CacheEntry *e = &cache[i];
        int age = e->loaded ? (int)(now - e->last_access) : -1;

        // Verificar deduplicacion: contar paginas con ref_count > 1
        int shared = 0;
        if (e->loaded) {
            for (int j = 0; j < e->num_pages; j++) {
                if (page_pool[e->page_indices[j]].ref_count > 1)
                    shared++;
            }
        }

        rpos += snprintf(rows + rpos, sizeof(rows) - rpos,
            "<tr><td>%s</td><td>%s</td><td>%d</td><td>%d</td><td>%d</td>"
            "<td style='color:%s'>%s</td><td>%s</td></tr>",
            e->resource, e->filename,
            e->total_size, e->num_pages, shared,
            e->loaded ? "#4ecca3" : "#e94560",
            e->loaded ? "Si" : "No",
            e->loaded ? (age < EVICTION_TIMEOUT ? "OK" : "Por descargar") : "Descargado");
    }
    pthread_mutex_unlock(&cache_mutex);

    // Generar la pagina HTML completa
    char *body = malloc(16384);
    if (!body) return;

    int blen = snprintf(body, 16384,
        "<!DOCTYPE html><html lang='es'><head><meta charset='UTF-8'>"
        "<meta http-equiv='refresh' content='2'>"
        "<title>Admin - UCO Server</title>"
        "<style>"
        "*{margin:0;padding:0;box-sizing:border-box;}"
        "body{font-family:'Segoe UI',sans-serif;background:linear-gradient(135deg,#1a1a2e,#16213e);color:#e0e0e0;min-height:100vh;}"
        "header{background:rgba(0,0,0,.3);padding:20px;text-align:center;border-bottom:2px solid #e94560;}"
        "h1,h2{color:#e94560;}.c{max-width:1000px;margin:30px auto;padding:0 20px;}"
        ".card{background:rgba(255,255,255,.05);border:1px solid rgba(255,255,255,.1);border-radius:12px;padding:25px;margin-bottom:20px;}"
        ".stats{display:flex;justify-content:center;flex-wrap:wrap;gap:20px;}"
        ".stat{text-align:center;padding:20px 30px;background:rgba(233,69,96,.12);border-radius:10px;min-width:180px;}"
        ".stat .n{font-size:2.5em;color:#e94560;font-weight:bold;}"
        ".stat .l{color:#aaa;margin-top:5px;font-size:.9em;}"
        "table{width:100%%;border-collapse:collapse;margin-top:15px;}"
        "th,td{padding:10px 8px;text-align:left;border-bottom:1px solid rgba(255,255,255,.08);font-size:.9em;}"
        "th{color:#e94560;font-weight:600;}"
        "a{color:#e94560;text-decoration:none;}"
        "footer{text-align:center;padding:20px;color:#555;}"
        "</style></head><body>"
        "<header><h1>Panel de Administracion</h1>"
        "<p>Estadisticas del servidor en tiempo real (auto-refresh 2s)</p></header>"
        "<div class='c'>"

        "<div class='card'><h2>Conexiones</h2>"
        "<div class='stats'>"
        "<div class='stat'><div class='n'>%ld</div><div class='l'>Historico total</div></div>"
        "<div class='stat'><div class='n'>%d</div><div class='l'>Concurrentes ahora</div></div>"
        "</div>"
        "<p style='text-align:center;margin-top:15px;color:#888;font-size:.85em;'>"
        "* Contadores protegidos por semaforo POSIX contra condiciones de carrera</p></div>"

        "<div class='card'><h2>Estado de Memoria Paginada</h2>"
        "<div class='stats'>"
        "<div class='stat'><div class='n'>%d B</div><div class='l'>Tamano de pagina</div></div>"
        "<div class='stat'><div class='n'>%d</div><div class='l'>Paginas activas</div></div>"
        "<div class='stat'><div class='n'>%d</div><div class='l'>Bytes en RAM</div></div>"
        "<div class='stat'><div class='n'>%d</div><div class='l'>Paginas libres</div></div>"
        "</div></div>"

        "<div class='card'><h2>Archivos en Cache</h2>"
        "<table><tr><th>Recurso</th><th>Archivo</th><th>Bytes</th><th>Paginas</th>"
        "<th>Compartidas</th><th>En RAM</th><th>Estado</th></tr>"
        "%s"
        "</table>"
        "<p style='margin-top:12px;color:#888;font-size:.85em;'>"
        "* Eviccion automatica tras %d segundos sin acceso. "
        "Paginas compartidas = segmentos deduplicados (ref_count > 1).</p></div>"

        "<p style='text-align:center;margin:20px 0;'>"
        "<a href='/'>Inicio</a> | <a href='/admin'>Refrescar</a></p>"
        "</div><footer>Quiz 3 - Sistemas Operacionales - UCO</footer>"
        "</body></html>",
        hist, conc,
        PAGE_SIZE, active_pages, used_bytes, MAX_PAGES - active_pages,
        rows,
        EVICTION_TIMEOUT);

    http_send_data(fd, "HTTP/1.1 200 OK", body, blen);
    free(body);
}

/* ================================================================
   PAGINA 404
   ================================================================ */
void send_404(int fd) {
    char *body =
        "<!DOCTYPE html><html><head><meta charset='UTF-8'><title>404</title>"
        "<style>body{font-family:sans-serif;background:#1a1a2e;color:#e0e0e0;"
        "display:flex;align-items:center;justify-content:center;min-height:100vh;}"
        "h1{color:#e94560;font-size:4em;}a{color:#e94560;}</style></head>"
        "<body><div style='text-align:center'><h1>404</h1>"
        "<p>Recurso no encontrado en cache ni en disco.</p>"
        "<p><a href='/'>Inicio</a> | <a href='/admin'>Admin</a></p>"
        "</div></body></html>";
    http_send(fd, "HTTP/1.1 404 Not Found", body, strlen(body));
}

/* ================================================================
   SERVIR UN RECURSO DESDE CACHE O DISCO
   Implementa los requisitos 2 y 3 del quiz
   ================================================================ */
void serve_resource(int fd, const char *resource) {
    int served = 0;

    // ---- PASO 1: Buscar en cache (RAM) ----
    pthread_mutex_lock(&cache_mutex);
    int idx = find_in_cache(resource);
    pthread_mutex_unlock(&cache_mutex);

    if (idx >= 0) {
        CacheEntry *e = &cache[idx];

        // Adquirir semaforo POSIX de la entrada
        // Esto evita que el hilo evictor descargue el contenido
        // mientras este hilo lo esta leyendo (requisito 5)
        sem_wait(e->sem);

        if (e->loaded) {
            // CASO A: Contenido esta en RAM -> servir desde RAM
            e->last_access = time(NULL);   // Actualizar marca de tiempo (Nota 1)

            int content_size;
            char *content = reconstruct_content(e, &content_size);
            sem_post(e->sem);  // Liberar semaforo

            if (content) {
                printf("  [RAM] Sirviendo '%s' desde memoria (%d bytes, %d paginas)\n",
                       resource, content_size, e->num_pages);
                http_send_data(fd, "HTTP/1.1 200 OK", content, content_size);
                free(content);
                served = 1;
            }
        } else {
            // CASO B: Entrada existe pero fue descargada de RAM -> recargar desde disco
            pthread_mutex_lock(&cache_mutex);
            if (load_file_content(e) == 0) {
                e->last_access = time(NULL);
                int content_size;
                char *content = reconstruct_content(e, &content_size);
                pthread_mutex_unlock(&cache_mutex);
                sem_post(e->sem);

                if (content) {
                    printf("  [DISCO->RAM] Recargando '%s' (%d bytes)\n",
                           resource, content_size);
                    http_send_data(fd, "HTTP/1.1 200 OK", content, content_size);
                    free(content);
                    served = 1;
                }
            } else {
                pthread_mutex_unlock(&cache_mutex);
                sem_post(e->sem);
            }
        }
    }

    // ---- PASO 2: No esta en cache, buscar archivo en disco (requisito 3) ----
    if (!served) {
        char filename[512];
        snprintf(filename, sizeof(filename), "%s.html", resource);

        if (access(filename, R_OK) == 0) {
            // Archivo encontrado en disco: cargar en cache y servir desde RAM
            pthread_mutex_lock(&cache_mutex);
            int result = register_file(filename);
            if (result == 0) {
                CacheEntry *e = &cache[cache_count - 1];
                e->last_access = time(NULL);
                int content_size;
                char *content = reconstruct_content(e, &content_size);
                pthread_mutex_unlock(&cache_mutex);

                if (content) {
                    printf("  [DISCO->RAM] Nuevo archivo '%s' cargado (%d bytes)\n",
                           resource, content_size);
                    http_send_data(fd, "HTTP/1.1 200 OK", content, content_size);
                    free(content);
                    served = 1;
                }
            } else {
                pthread_mutex_unlock(&cache_mutex);
            }
        }
    }

    // ---- PASO 3: No encontrado ni en cache ni en disco ----
    if (!served) {
        printf("  [404] Recurso '%s' no encontrado\n", resource);
        send_404(fd);
    }
}

/* ================================================================
   EXTRACCION DE RUTA HTTP
   "GET /contacto HTTP/1.1\r\n..." -> "/contacto"
   ================================================================ */
void extract_path(const char *request, char *path, int path_size) {
    const char *start = strchr(request, ' ');
    if (!start) { strncpy(path, "/", path_size); return; }
    start++;
    const char *end = strchr(start, ' ');
    if (!end) { strncpy(path, "/", path_size); return; }
    int len = end - start;
    if (len >= path_size) len = path_size - 1;
    strncpy(path, start, len);
    path[len] = '\0';
}

/* ================================================================
   HILO CLIENTE - Atiende una conexion en un hilo independiente
   Cada solicitud de navegador se gestiona en su propio hilo
   ================================================================ */
void *client_handler(void *arg) {
    int connfd = *(int *)arg;
    free(arg);

    // Incrementar contadores protegidos por semaforo POSIX (requisito 4)
    // sem_wait/sem_post actuan como mutex, evitando condiciones de carrera
    // cuando multiples hilos modifican los contadores simultaneamente
    sem_wait(stats_sem);
    total_connections++;
    concurrent_connections++;
    int conn_num = (int)total_connections;
    sem_post(stats_sem);

    printf("\n[Conexion #%d | Hilo %lu | Concurrentes: %d]\n",
           conn_num, (unsigned long)pthread_self(), concurrent_connections);

    // Leer solicitud HTTP del cliente
    char buff[BUFFER_SIZE];
    memset(buff, 0, sizeof(buff));
    read(connfd, buff, sizeof(buff) - 1);

    // Solo procesar solicitudes GET
    if (strncmp("GET ", buff, 4) == 0) {
        char path[256];
        extract_path(buff, path, sizeof(path));
        printf("  Ruta solicitada: %s\n", path);

        if (strcmp(path, "/") == 0) {
            send_index_page(connfd);
        }
        else if (strcmp(path, "/favicon.ico") == 0) {
            // Ignorar favicon silenciosamente
            http_send(connfd, "HTTP/1.1 404 Not Found", "", 0);
        }
        else if (strcmp(path, "/admin") == 0) {
            // Pagina de administracion (requisito 4)
            send_admin_page(connfd);
        }
        else {
            // Recurso dinamico: /contacto -> contacto.html
            char *resource = path + 1;  // Quitar el '/' inicial
            serve_resource(connfd, resource);
        }
    } else {
        http_send(connfd, "HTTP/1.1 405 Method Not Allowed",
                  "<html><body><h1>405 - Metodo no permitido</h1></body></html>", 55);
    }

    // Cerrar la conexion (requisito 3 del quiz 2: una conexion por solicitud)
    close(connfd);

    // Decrementar conexiones concurrentes (protegido por semaforo)
    sem_wait(stats_sem);
    concurrent_connections--;
    sem_post(stats_sem);

    printf("[Conexion #%d cerrada | Concurrentes: %d]\n", conn_num, concurrent_connections);
    return NULL;
}

/* ================================================================
   HILO EVICTOR - Descarga de RAM contenido sin uso (requisito 5)
   Revisa periodicamente cada entrada del cache. Si el contenido
   no ha sido accedido en los ultimos EVICTION_TIMEOUT segundos,
   lo descarga de la memoria RAM liberando sus paginas.

   Usa semaforo POSIX por cada estructura de contenido para evitar
   descargar contenido que esta siendo leido por un hilo cliente.
   ================================================================ */
void *evictor_thread(void *arg) {
    (void)arg;  // No usado

    printf("[Evictor] Hilo de eviccion iniciado (intervalo: %ds, timeout: %ds)\n\n",
           EVICTION_INTERVAL, EVICTION_TIMEOUT);

    while (1) {
        sleep(EVICTION_INTERVAL);

        time_t now = time(NULL);

        for (int i = 0; i < cache_count; i++) {
            CacheEntry *e = &cache[i];

            if (!e->loaded) continue;  // Ya descargado, saltar

            // Intentar adquirir el semaforo de forma NO bloqueante
            // Si otro hilo esta leyendo este archivo, sem_trywait falla
            // y se omite la eviccion (no se descarga mientras se lee)
            if (sem_trywait(e->sem) == 0) {
                // Semaforo adquirido: ningun hilo esta leyendo este archivo

                if (e->loaded && (now - e->last_access) >= EVICTION_TIMEOUT) {
                    // Han pasado mas de 30 segundos sin acceso: descargar de RAM
                    printf("[Evictor] Descargando '%s' de RAM (sin uso por %ld segundos)\n",
                           e->resource, (long)(now - e->last_access));

                    pthread_mutex_lock(&cache_mutex);
                    release_pages(e);   // Liberar paginas (decrementa ref_count)
                    pthread_mutex_unlock(&cache_mutex);
                }

                sem_post(e->sem);  // Liberar semaforo
            }
            // Si sem_trywait fallo: un hilo cliente esta leyendo, no descargar
        }
    }

    return NULL;
}

/* ================================================================
   LIMPIEZA AL CERRAR (Ctrl+C)
   Libera semaforos POSIX nombrados
   ================================================================ */
void cleanup_handler(int sig) {
    (void)sig;
    printf("\n\n[Servidor] Cerrando... limpiando semaforos.\n");

    // Cerrar y eliminar semaforos de archivos
    for (int i = 0; i < cache_count; i++) {
        if (cache[i].sem && cache[i].sem != SEM_FAILED) {
            sem_close(cache[i].sem);
            sem_unlink(cache[i].sem_name);
        }
    }

    // Cerrar y eliminar semaforo de estadisticas
    if (stats_sem && stats_sem != SEM_FAILED) {
        sem_close(stats_sem);
        sem_unlink("/ws_stats");
    }

    // Cerrar socket del servidor
    if (server_sockfd >= 0) close(server_sockfd);

    printf("[Servidor] Terminado.\n");
    exit(0);
}

/* ================================================================
   FUNCION PRINCIPAL
   ================================================================ */
int main() {
    server_pid = getpid();

    // Registrar manejador de senales para limpieza al cerrar con Ctrl+C
    signal(SIGINT, cleanup_handler);

    // Inicializar semaforo POSIX para estadisticas (requisito 4)
    // Se usa para proteger total_connections y concurrent_connections
    // contra condiciones de carrera entre los hilos de ejecucion
    sem_unlink("/ws_stats");
    stats_sem = sem_open("/ws_stats", O_CREAT | O_EXCL, 0644, 1);
    if (stats_sem == SEM_FAILED) {
        perror("sem_open stats");
        exit(1);
    }

    // Inicializar pool de paginas
    init_page_pool();

    // Requisito 1: Cargar todos los archivos .html del directorio actual en RAM
    load_all_html_files();

    // Crear socket TCP
    server_sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_sockfd == -1) {
        printf("Error: creacion del socket fallo.\n");
        exit(1);
    }
    printf("Socket TCP creado.\n");

    // Permitir reusar el puerto inmediatamente
    int opt = 1;
    setsockopt(server_sockfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    // Configurar direccion del servidor
    struct sockaddr_in servaddr;
    memset(&servaddr, 0, sizeof(servaddr));
    servaddr.sin_family = AF_INET;
    servaddr.sin_addr.s_addr = htonl(INADDR_ANY);
    servaddr.sin_port = htons(PORT);

    // Bind
    if (bind(server_sockfd, (SA *)&servaddr, sizeof(servaddr)) != 0) {
        printf("Error: bind fallo.\n");
        exit(1);
    }
    printf("Socket enlazado al puerto %d.\n", PORT);

    // Listen
    if (listen(server_sockfd, 10) != 0) {
        printf("Error: listen fallo.\n");
        exit(1);
    }

    printf("Servidor HTTP multi-hilo escuchando en http://localhost:%d\n", PORT);
    printf("Rutas: / (inicio) | /admin (estadisticas) | /recurso (recurso.html)\n");
    printf("Presione Ctrl+C para detener.\n");

    // Requisito 5: Iniciar hilo evictor en segundo plano
    pthread_t evictor_tid;
    pthread_create(&evictor_tid, NULL, evictor_thread, NULL);
    pthread_detach(evictor_tid);

    // Ciclo principal: aceptar conexiones indefinidamente
    struct sockaddr_in cli;
    socklen_t cli_len = sizeof(cli);

    while (1) {
        int connfd = accept(server_sockfd, (SA *)&cli, &cli_len);
        if (connfd < 0) {
            perror("accept");
            continue;
        }

        // Crear un hilo para atender al cliente (atencion concurrente)
        int *arg = malloc(sizeof(int));
        *arg = connfd;

        pthread_t tid;
        pthread_create(&tid, NULL, client_handler, arg);
        pthread_detach(tid);  // Hilo se libera automaticamente al terminar
    }

    close(server_sockfd);
    return 0;
}

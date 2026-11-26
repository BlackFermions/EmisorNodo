# Certificados de este nodo

Aquí van tres archivos, distintos en cada Raspberry Pi:

| Archivo | Qué es |
|---|---|
| `ca.crt` | Certificado de la CA: con él el nodo comprueba que habla con el broker verdadero |
| `nodo.crt` | Certificado del nodo; su nombre (CN) es el ID del nodo |
| `nodo.key` | Clave privada del nodo (permisos 600; no se comparte ni se sube a git) |

No están en git a propósito.

package dht

import (
	"net/rpc"
	"sync"
)

type NodoChord struct {
	ID             int
	Direccion      string
	Sucesor        string
	SucesorID      int
	Predecesor     string
	PredecesorID   int
	FingerTable    [3]string
	FingerTableIDs [3]int
	Datos          map[int]string
	mu             sync.RWMutex
}

// TODO 8: Implementar NuevoNodo.
func NuevoNodo(id int, direccion, sucesor string, sucesorID int, predecesor string, predecesorID int) *NodoChord {
	n := &NodoChord{
		ID:           id,
		Direccion:    direccion,
		Sucesor:      sucesor,
		SucesorID:    sucesorID,
		Predecesor:   predecesor,
		PredecesorID: predecesorID,
		Datos:        make(map[int]string),
	}
	for i := 0; i < 3; i++ {
		n.FingerTable[i] = sucesor
		n.FingerTableIDs[i] = sucesorID
	}
	return n
}

func (n *NodoChord) ActualizarAnillo(sucesor string, sucesorID int, predecesor string, predecesorID int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Sucesor = sucesor
	n.SucesorID = sucesorID
	n.Predecesor = predecesor
	n.PredecesorID = predecesorID
	for i := 0; i < 3; i++ {
		n.FingerTable[i] = sucesor
		n.FingerTableIDs[i] = sucesorID
	}
}

// TODO 12: Implementar entre.
// (inicio, fin] en un anillo circular (0 a 255)
func entre(valor, inicio, fin int) bool {
	// Normalizamos por si acaso
	valor = valor % 256
	inicio = inicio % 256
	fin = fin % 256

	if inicio == fin {
		return true // El nodo es el único en el anillo y responsable de todo
	}
	if inicio < fin {
		return valor > inicio && valor <= fin
	}
	// Si inicio > fin, es porque el rango cruza el límite del 0 en el anillo
	return valor > inicio || valor <= fin
}

// TODO 9: Implementar EsResponsable.
func (n *NodoChord) EsResponsable(clave int) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return entre(clave, n.PredecesorID, n.ID)
}

// TODO 10: Implementar MejorSalto.
func (n *NodoChord) MejorSalto(clave int) string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	// Como la FingerTable de esta práctica simplificada solo apunta
	// al sucesor, devolvemos siempre el Sucesor para hacer O(N) logico.
	return n.Sucesor
}

// TODO 11: Implementar Almacenar y Obtener.
func (n *NodoChord) Almacenar(clave int, valor string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Datos[clave] = valor
}

func (n *NodoChord) Obtener(clave int) (string, bool) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	v, ok := n.Datos[clave]
	return v, ok
}

// --- Servicio RPC ---

type ArgsStore struct {
	Clave int
	Valor string
}

type RespStore struct {
	NodoID          int
	NodoResponsable string
}

type ArgsLookup struct {
	Clave int
}

type RespLookup struct {
	Valor           string
	Encontrado      bool
	NodoID          int
	NodoResponsable string
}

type ServicioChord struct {
	Nodo *NodoChord
}

// TODO 13: Implementar Almacenar (RPC).
func (s *ServicioChord) Almacenar(args ArgsStore, resp *RespStore) error {
	if s.Nodo.EsResponsable(args.Clave) {
		s.Nodo.Almacenar(args.Clave, args.Valor)
		resp.NodoID = s.Nodo.ID
		resp.NodoResponsable = s.Nodo.Direccion
		return nil
	}

	salto := s.Nodo.MejorSalto(args.Clave)
	cliente, err := rpc.Dial("tcp", salto)
	if err != nil {
		return err // Error de ruteo si el nodo cayó
	}
	defer cliente.Close()
	return cliente.Call("ServicioChord.Almacenar", args, resp)
}

// TODO 14: Implementar Obtener (RPC).
func (s *ServicioChord) Obtener(args ArgsLookup, resp *RespLookup) error {
	if s.Nodo.EsResponsable(args.Clave) {
		val, ok := s.Nodo.Obtener(args.Clave)
		resp.Encontrado = ok
		resp.Valor = val
		resp.NodoID = s.Nodo.ID
		resp.NodoResponsable = s.Nodo.Direccion
		return nil
	}

	salto := s.Nodo.MejorSalto(args.Clave)
	cliente, err := rpc.Dial("tcp", salto)
	if err != nil {
		return err
	}
	defer cliente.Close()
	return cliente.Call("ServicioChord.Obtener", args, resp)
}
// ObtenerFingerTable devuelve una copia segura de la tabla para el endpoint de estado
func (n *NodoChord) ObtenerFingerTable() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return []string{n.FingerTable[0], n.FingerTable[1], n.FingerTable[2]}
}
package main

import (
	"encoding/json"
	"fmt"
	"io/ioutil"
	"log"
	"net/http"
	"sync"
	"time"
)

type Product struct {
	Product_id int64   `json:"product_id"`
	Name       string  `json:"name"`
	Price      float64 `json:"price"`
}

type User struct {
	User_id    int64  `json:"user_id"`
	Username   string `json:"username"`
	Email      string `json:"email"`
	Password   string `json:"password"`
	Created_at string `json:"created_at"`
	Updated_at string `json:"updated_at"`
}

type FullInfo struct {
	Products []Product `json:"products"`
	Users    []User    `json:"users"`
	Message  string    `json:"message"`
}

// Haciendo la petición al servicio de Spring
func fetchProducts(client *http.Client, ch chan []Product, errCh chan error) {
	resp, err := client.Get("http://localhost:8081/products")
	if err != nil {
		errCh <- fmt.Errorf("error when obtaining products: %v", err)
		ch <- nil
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		errCh <- fmt.Errorf("product service returned state %d", resp.StatusCode)
		ch <- nil
		return
	}

	body, err := ioutil.ReadAll(resp.Body)
	if err != nil {
		errCh <- fmt.Errorf("error when reading product response: %v", err)
		ch <- nil
		return
	}

	var products []Product
	if err := json.Unmarshal(body, &products); err != nil {
		errCh <- fmt.Errorf("error when decoding JSON from products: %v", err)
		ch <- nil
		return
	}
	ch <- products
}

// Haciendo la petición al servicio de NestJS
func fetchUsers(client *http.Client, ch chan []User, errCh chan error) {
	resp, err := client.Get("http://localhost:3000/user")
	if err != nil {
		errCh <- fmt.Errorf("error when obtaining users: %v", err)
		ch <- nil
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		errCh <- fmt.Errorf("user service returned state %d", resp.StatusCode)
		ch <- nil
		return
	}

	body, err := ioutil.ReadAll(resp.Body)
	if err != nil {
		errCh <- fmt.Errorf("error when reading user response: %v", err)
		ch <- nil
		return
	}

	var users []User
	if err := json.Unmarshal(body, &users); err != nil {
		errCh <- fmt.Errorf("error when decoding JSON from users: %v", err)
		ch <- nil
		return
	}
	ch <- users
}

func orchestratorHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Cliente HTTP con timeout para evitar esperas indefinidas
	client := &http.Client{Timeout: 5 * time.Second}

	// Canales para recibir los resultados de las gorutinas
	productsCh := make(chan []Product)
	usersCh := make(chan []User)
	errCh := make(chan error, 2) // Buffer de 2 para errores de ambas gorutinas

	var wg sync.WaitGroup // WaitGroup para esperar a que ambas gorutinas terminen
	wg.Add(2)             // Añadimos 2 al contador del WaitGroup (una por cada gorutina)

	// Iniciar gorutina para obtener productos
	go func() {
		defer wg.Done() // Marca esta gorutina como "hecha" cuando termina
		fetchProducts(client, productsCh, errCh)
	}()

	// Iniciar gorutina para obtener usuarios
	go func() {
		defer wg.Done() // Marca esta gorutina como "hecha" cuando termina
		fetchUsers(client, usersCh, errCh)
	}()

	// Cerrar los canales de resultados después de que las gorutinas hayan terminado
	go func() {
		wg.Wait() // Espera a que ambas gorutinas llamen a wg.Done()
		close(productsCh)
		close(usersCh)
		close(errCh) // Cerrar el canal de errores también
	}()

	// Recopilar resultados de los canales
	var products []Product
	var users []User
	var errors []string

	// Recopilar errores y resultados
	loop:
		for range [2]struct{}{} { // Esperamos 2 resultados (o errores)
			select {
			case p := <-productsCh:
				if p != nil {
					products = p
				}
			case u := <-usersCh:
				if u != nil {
					users = u
				}
			case err := <-errCh:
				if err != nil {
					errors = append(errors, err.Error())
				}
			case <-time.After(6 * time.Second): // Timeout para la espera de resultados
				errors = append(errors, "Timeout esperando resultados de los servicios")
				break loop
			}
		}

	// Preparar la respuesta final
	respuesta := FullInfo{
		Products: products,
		Users:    users,
		Message:  "Datos combinados exitosamente desde Spring y NestJS",
	}

	// Si hubo errores, incluirlos en el mensaje o en un campo de errores
	if len(errors) > 0 {
		respuesta.Message = "Advertencia: Algunos datos no pudieron ser obtenidos. Errores: " + fmt.Sprintf("%v", errors)
		w.WriteHeader(http.StatusPartialContent) // Opcional: indicar contenido parcial si hay errores
	} else {
		w.WriteHeader(http.StatusOK)
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(respuesta); err != nil {
		log.Printf("Error al escribir respuesta JSON: %v", err)
		http.Error(w, "Error interno del servidor", http.StatusInternalServerError)
	}
}

func main() {
	// Definir el endpoint del orquestador
	http.HandleFunc("/informacion-completa", orchestratorHandler)

	port := ":8080"
	log.Printf("Orquestador Go escuchando en http://localhost%s", port)
	log.Fatal(http.ListenAndServe(port, nil))
}

package main

import (
	"bufio"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strings"
	"sync"
	"time"
)

type Task struct {
	ID      int
	Payload string
}

func processTask(t Task) (string, error) {
	time.Sleep(time.Duration(100+rand.Intn(400)) * time.Millisecond)
	runes := []rune(t.Payload)
	for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
		runes[i], runes[j] = runes[j], runes[i]
	}
	out := strings.ToUpper(string(runes))
	return fmt.Sprintf("%s | worker=? | task=%d | input=%q | output=%q", time.Now().Format(time.RFC3339), t.ID, t.Payload, out), nil
}

func worker(id int, tasks <-chan Task, results chan<- string, wg *sync.WaitGroup) {
	defer wg.Done()
	defer func() {
		if r := recover(); r != nil {
			log.Printf("worker-%d recovered from panic: %v", id, r)
		}
	}()
	log.Printf("worker-%d START", id)
	for t := range tasks {
		line, err := processTask(t)
		if err != nil {
			log.Printf("worker-%d error on task %d: %v", id, t.ID, err)
			continue
		}
		results <- fmt.Sprintf("%s | worker=%d", line, id)
		log.Printf("worker-%d completed task %d", id, t.ID)
	}
	log.Printf("worker-%d STOP", id)
}

func writer(outPath string, results <-chan string, done chan<- struct{}) {
	f, err := os.Create(outPath)
	if err != nil {
		log.Printf("writer error: %v", err)
		close(done)
		return
	}
	defer func() {
		if err := f.Close(); err != nil {
			log.Printf("writer close error: %v", err)
		}
		close(done)
	}()

	buf := bufio.NewWriter(f)
	defer func() {
		if err := buf.Flush(); err != nil {
			log.Printf("writer flush error: %v", err)
		}
	}()

	for line := range results {
		if _, err := buf.WriteString(line + "\n"); err != nil {
			log.Printf("writer write error: %v", err)
		}
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	const numTasks = 40
	numWorkers := 4

	logFile := "go_run.log"
	logF, err := os.Create(logFile)
	if err == nil {
		defer logF.Close()
		log.SetOutput(logF)
	} else {
		log.Printf("failed to create log file: %v", err)
	}

	outFile := "go_results.txt"

	tasks := make(chan Task)
	results := make(chan string, 64)
	done := make(chan struct{})

	go writer(outFile, results, done)

	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go worker(i, tasks, results, &wg)
	}

	go func() {
		for i := 0; i < numTasks; i++ {
			tasks <- Task{ID: i, Payload: fmt.Sprintf("payload-%d", i)}
		}
		close(tasks)
	}()

	wg.Wait()
	close(results)
	<-done

	fmt.Printf("Run complete. Results written to %s\n", outFile)
	fmt.Printf("Log written to %s\n", logFile)
}

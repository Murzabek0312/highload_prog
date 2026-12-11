package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"
)

var eventTypes = []string{"view", "click", "add_to_cart", "purchase", "refund"}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "Использование: events generate|map|aggregate")
		os.Exit(1)
	}

	output := bufio.NewWriter(os.Stdout)
	var err error
	switch os.Args[1] {
	case "generate":
		err = generate(output)
	case "map":
		err = mapEvents(os.Stdin, output, os.Stderr)
	case "aggregate":
		err = aggregate(os.Stdin, output)
	default:
		err = fmt.Errorf("неизвестная команда %q", os.Args[1])
	}
	if err == nil {
		err = output.Flush()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func generate(output io.Writer) error {
	const bytesTarget = 220 * 1024 * 1024
	start := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	for id, written := 1, 0; written < bytesTarget; id++ {
		var line string
		if id%1009 == 0 {
			// Контрольные битые строки нужны для проверки пользовательского счётчика.
			line = "broken,row\n"
		} else {
			eventType := eventTypes[id%len(eventTypes)]
			producedAt := start.Add(time.Duration(id) * time.Second).Format(time.RFC3339)
			amount := id % 50000
			line = fmt.Sprintf("%d,%d,%s,%s,%d.%02d\n",
				id, 1+id%100000, eventType, producedAt, amount/100, amount%100)
		}
		n, err := io.WriteString(output, line)
		if err != nil {
			return err
		}
		written += n
	}
	return nil
}

func mapEvents(input io.Reader, output, counters io.Writer) error {
	const maxLineSize = 64 * 1024
	reader := bufio.NewReaderSize(input, maxLineSize)
	badRows := 0
	for {
		line, readErr := reader.ReadSlice('\n')
		if readErr == bufio.ErrBufferFull {
			// Пропускаем остаток длинной строки, сохраняя ограничение на размер буфера.
			badRows++
			for readErr == bufio.ErrBufferFull {
				_, readErr = reader.ReadSlice('\n')
			}
		} else if len(line) > 0 && (readErr == nil || readErr == io.EOF) {
			text := strings.TrimSuffix(strings.TrimSuffix(string(line), "\n"), "\r")
			eventType, cents, ok := parseEvent(text)
			if !ok {
				badRows++
			} else if _, err := fmt.Fprintf(output, "%s\t1\t%d\n", eventType, cents); err != nil {
				return err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	if badRows > 0 {
		_, err := fmt.Fprintf(counters, "reporter:counter:Events,Bad rows,%d\n", badRows)
		return err
	}
	return nil
}

func parseEvent(line string) (string, int64, bool) {
	fields := strings.Split(line, ",")
	if len(fields) != 5 {
		return "", 0, false
	}
	eventID, eventErr := strconv.ParseUint(fields[0], 10, 64)
	userID, userErr := strconv.ParseUint(fields[1], 10, 64)
	_, timeErr := time.Parse(time.RFC3339, fields[3])
	if eventErr != nil || userErr != nil || timeErr != nil || eventID == 0 || userID == 0 {
		return "", 0, false
	}
	eventType := fields[2]
	if eventType == "" || strings.ContainsRune(eventType, '\t') {
		return "", 0, false
	}

	// Храним суммы в сотых долях, чтобы combiner не менял точность результата.
	whole, fraction, found := strings.Cut(fields[4], ".")
	if !found || len(fraction) != 2 || fraction[0] < '0' || fraction[0] > '9' || fraction[1] < '0' || fraction[1] > '9' {
		return "", 0, false
	}
	if _, err := strconv.ParseInt(whole, 10, 32); err != nil {
		return "", 0, false
	}
	cents, err := strconv.ParseInt(whole+fraction, 10, 64)
	return eventType, cents, err == nil
}

func aggregate(input io.Reader, output io.Writer) error {
	scanner := bufio.NewScanner(input)
	var key string
	var count, cents int64
	for scanner.Scan() {
		fields := strings.Split(scanner.Text(), "\t")
		if len(fields) != 3 {
			return errors.New("ожидалась запись из трёх полей")
		}
		rowCount, countErr := strconv.ParseInt(fields[1], 10, 64)
		rowCents, centsErr := strconv.ParseInt(fields[2], 10, 64)
		if countErr != nil || centsErr != nil {
			return fmt.Errorf("неверная частичная сумма: %q", scanner.Text())
		}

		// Hadoop передаёт записи в порядке ключей.
		if key != "" && key != fields[0] {
			if _, err := fmt.Fprintf(output, "%s\t%d\t%d\n", key, count, cents); err != nil {
				return err
			}
			count, cents = 0, 0
		}
		key = fields[0]
		count += rowCount
		cents += rowCents
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if key != "" {
		_, err := fmt.Fprintf(output, "%s\t%d\t%d\n", key, count, cents)
		return err
	}
	return nil
}

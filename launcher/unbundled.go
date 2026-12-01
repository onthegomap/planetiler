//go:build unbundled

package main

// An unbundled build (`make unbundled`, for the Homebrew formula) embeds neither Java nor planetiler.jar. It runs the
// planetiler.jar and training/ data next to the executable on the Java in JAVA_HOME (brew's openjdk).
var payload []byte

const payloadID = ""

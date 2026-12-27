package io.github.trysac.ktor_sse_hub

/** The input is empty or holds only whitespace; the message is `input is blank`. */
public class BlankInputException : IllegalArgumentException("input is blank")

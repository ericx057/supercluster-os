package audit

func NewInMemoryWriter(opts ...WriterOption) Writer {
	return NewChainWriter(NewInMemSink(), NewContentScanner(), newNoopEncryptor(), opts...)
}

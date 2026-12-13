// The Otter backend adapter lives in its own module so the core coherent library
// stays dependency-free. Import it only if you want an Otter-backed Cache.
module github.com/sagarsinghdev/coherent/contrib/otter

go 1.26.0

require (
	github.com/maypok86/otter/v2 v2.4.0
	github.com/sagarsinghdev/coherent v0.2.0
)
